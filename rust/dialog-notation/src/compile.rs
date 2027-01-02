//! Compiling a primitive rule to what Dialog-DB runs.
//!
//! Nothing here evaluates anything. A primitive rule becomes the
//! descriptors Dialog-DB already has, and Dialog-DB plans and runs
//! them:
//!
//! | primitive | Dialog-DB |
//! |---|---|
//! | `(assert A)`, `(retract A)` with no premise | a [`ConceptStatement`], asserted or retracted |
//! | `(assert A)` of claims on the channel, with no premise | a [`ConceptStatement`], dispatched: a command, which holds one round |
//! | a bare head with premises | a [`DeductiveRule`] |
//! | a bare head with premises, a field of it a fold, `(count ?t)` | nothing yet: Dialog-DB refuses a fold in a rule that derives |
//! | `(assert A)`, `(retract A)` with premises | an [`InductiveRule`] |
//! | `(assert A)` of claims on the channel, with premises | an [`InductiveRule`] over a concept marked to hold one round |
//! | `(:id domain {:name term …})` | the entity `entity-derive` makes of the domain and the record of its parts, each value under its field's name: of the domain `entity.from`, the engine's `entity-from` of that record |
//! | `(report A)` with one read as its premise | a [`ConceptQuery`] |
//! | `(report A)` with any other premises | a [`DeductiveRule`] deriving the report, and a [`ConceptQuery`] of it |
//! | `(report A)` whose premises ask `syntax-read` | a [`PremiseQuery`] of them, and no rule: a rule cannot hold it ([`crate::supplied`]) |
//! | `:description "…"` on a rule Dialog-DB keeps | a [`ConceptStatement`] asserting `syntax.meta/description` of the rule's entity |
//!
//! A primitive rule has one head, as a Dialog-DB rule has. What Dialog-DB
//! has no counterpart for comes back as [`Error::Unsupported`], never as
//! something close.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::LazyLock;

use dialog_corpus::{Entity, Relation, Value};
#[cfg(feature = "repository")]
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::concept::descriptor::ConceptStatement;
use dialog_query::constraint::Constraint;
use dialog_query::definition::Definition;
use dialog_query::definition::syntax::SyntaxRule;
use dialog_query::error::TypeError;
use dialog_query::formula::name::{engine, respelled};
#[cfg(feature = "repository")]
use dialog_query::proposition::shaped::{Selected, Shaped};
use dialog_query::query::PremiseQuery;
#[cfg(feature = "repository")]
use dialog_query::query::PremiseRow;
use dialog_query::supplied::{SyntaxExpandQuery, SyntaxReadQuery, SyntaxStoredQuery};
use dialog_query::type_system::{Primitive, Type as ValueKind};
use dialog_query::types::Type as CorpusType;
use dialog_query::{
    Any, AttributeDescriptor, ConceptConclusion, ConceptQuery, DeductiveRule,
    DeductiveRuleDescriptor, FormulaQuery, InductiveRule, InductiveRuleDescriptor, ListPattern,
    MapPattern, Negation, Parameters as Cells, Pattern, Premise as DialogPremise, Proposition,
    ResolverQuery, Schema, SetPart, Term as Variable,
};
use serde_json::{Map, Value as Json, json};

use crate::Error;
use crate::pattern::{REST, rest_of};
use crate::phase::claim::Type;
use crate::phase::compile::Lowers;
use crate::phase::primitive::RESOLVERS;
use crate::primitive::{
    Field, Formula, Head, Keyed, LIST, Premise, QUASIQUOTE, QUOTE, Read, Rule, TYPED, TYPES, Term,
    list_in_place, sized, type_uri,
};
use crate::syntax::{self, Parameters, Syntax};

/// A rule to install, and what it is as its author wrote it.
#[derive(Debug, Clone, PartialEq)]
pub struct Defined<R> {
    /// The rule the engine plans and runs.
    pub rule: R,
    /// The definition, made of what was written once its names are resolved
    /// and of nothing the engine's rule is given beside. `None` of a rule the
    /// notation makes of its own older tree, which has none to hand.
    pub definition: Option<Definition>,
}

impl<R> From<R> for Defined<R> {
    fn from(rule: R) -> Self {
        Defined {
            rule,
            definition: None,
        }
    }
}

impl<R> Deref for Defined<R> {
    type Target = R;

    fn deref(&self) -> &R {
        &self.rule
    }
}

/// One thing to do with a branch.
///
/// An embedder applies a document's steps with
/// `apply`, the crate's one driver, which runs them as
/// one transaction whose forms have no order. One that drives the steps
/// itself keeps that only by doing what `apply` does: reading each
/// [`Write`] and staging every retraction before anything else, and
/// answering queries and selects after the commit.
#[derive(Debug, Clone)]
pub enum Step {
    /// Facts to assert.
    Assert(ConceptStatement),
    /// A fact about a definition under `dialog.meta/`, said on its form
    /// with a key of no namespace, `@name :todo/card`: the engine's own to
    /// write.
    Relate(crate::relate::Meta),
    /// Facts to retract.
    Retract(ConceptStatement),
    /// A command to issue: facts that hold for one round.
    Issue(ConceptStatement),
    /// A rule to install, deriving a relation.
    Deduce(Box<Defined<DeductiveRule>>),
    /// A rule to install, writing when its premises come to hold.
    Induce(Box<Defined<InductiveRule>>),
    /// A rule about syntax to store, for the forms its operator is applied
    /// in: what [`check`](crate::check()) makes of one.
    Syntax(Box<SyntaxRule>),
    /// A concept whose facts hold one round: what a rule issues as a
    /// command. The branch is told so beside the rule that issues it.
    Transient(Entity),
    /// A query to run.
    Query(Box<Query>),
    /// A write to make once, of every match of its premises: a write at
    /// the top level, never installed.
    Write(Box<Write>),
    /// A rule whose value is structured, with repeats in it: the shape a
    /// select or a subscription of its value is kept by
    /// (`design/views/differential-subscriptions.md`). Nothing of it is
    /// written to a branch.
    Shaped(Box<crate::view::shape::Shaped>),
    /// A select of a view: answered by folding the first frame of its
    /// subscription, and kept by the same levels. Nothing of it is written. A
    /// select of a list or a record a rule builds is a [`Step::Query`].
    Subscribed(Box<crate::view::shape::Subscription>),
    /// A stored definition to uninstall, by its entity: the facts it is
    /// found by go, and its body stays to be read; a claim goes whole. They
    /// are read from the branch when the document is applied, so one stored
    /// in an earlier body format is taken as well.
    Unrule(Entity),
}

/// A retraction at the top level by pattern, `(retract (p:1 :post/tag* _))`:
/// what the pattern matches, and the retraction each match makes. `apply`
/// reads the matches as the document finds them, before anything it writes is
/// staged, with [`Query::rule`] laid over that read alone, and stages each
/// match's [`statement`](Self::statement) retracted.
///
/// Plumbing: an embedder applies a document with [`stage`](crate::stage)
/// and [`answer`](crate::answer), and should prefer them over this.
#[derive(Debug, Clone)]
pub struct Write {
    /// What the premises match, as a query whose row is every variable
    /// the write holds.
    pub query: Query,
    head: Read,
}

impl Write {
    /// The facts one match retracts: the head with each variable as the
    /// match bound it.
    pub fn statement(&self, conclusion: &ConceptConclusion) -> Result<ConceptStatement, Error> {
        let row = self.query.row(conclusion)?;
        let mut values: BTreeMap<String, Term> = BTreeMap::new();
        if let (Term::Variable(name), Some([entity, ..])) = (
            &self.head.entity,
            row.operand().map(|operand| operand.items.as_slice()),
        ) {
            values.insert(name.clone(), crate::primitive::term(entity)?);
        }
        for (label, value) in row.operand().into_iter().flat_map(|operand| &operand.terms) {
            values.insert(label.clone(), crate::primitive::term(value)?);
        }
        fn bound(term: &Term, values: &BTreeMap<String, Term>) -> Result<Term, Error> {
            Ok(match term {
                Term::Variable(name) => values.get(name).cloned().ok_or_else(|| {
                    Error::Refused(format!("a match of the premises binds no ?{name}"))
                })?,
                Term::Formula(formula) => Term::Formula(Box::new(Formula {
                    name: formula.name.clone(),
                    subject: formula
                        .subject
                        .as_ref()
                        .map(|subject| bound(subject, values))
                        .transpose()?,
                    labelled: formula
                        .labelled
                        .iter()
                        .map(|(label, part)| Ok((label.clone(), bound(part, values)?)))
                        .collect::<Result<_, Error>>()?,
                })),
                other => other.clone(),
            })
        }
        let mut head = self.head.clone();
        head.entity = bound(&head.entity, &values)?;
        for field in &mut head.fields {
            field.term = bound(&field.term, &values)?;
            if let Some(layer) = &mut field.layer {
                *layer = bound(layer, &values)?;
            }
            if let Some((key, _)) = &mut field.key {
                *key = bound(key, &values)?;
            }
        }
        statement(&head, false)
    }
}

/// Every variable a term holds, in a formula too.
fn variables(term: &Term, into: &mut Vec<String>) {
    match term {
        Term::Variable(name) if !into.contains(name) => into.push(name.clone()),
        Term::Formula(formula) => {
            formula
                .subject
                .iter()
                .for_each(|subject| variables(subject, into));
            formula
                .labelled
                .iter()
                .for_each(|(_, part)| variables(part, into));
        }
        Term::Struct(form) => {
            let mut inside = Vec::new();
            form.variables(&mut inside);
            for name in inside {
                if !into.contains(&name) {
                    into.push(name);
                }
            }
        }
        _ => {}
    }
}

/// `term` with each formula that computes a value lifted out of it into
/// a premise of a write, `(?v + 1 = [once-0])`, and the variable it
/// binds left in its place. A type, `(:integer …)`, and `(:id …)` stay:
/// a write fills them from what its variables were bound to.
fn computed(term: &Term, when: &mut Vec<Premise>, lifted: &mut usize) -> Term {
    let Term::Formula(formula) = term else {
        return term.clone();
    };
    let mut formula = formula.as_ref().clone();
    formula.subject = formula
        .subject
        .as_ref()
        .map(|subject| computed(subject, when, lifted));
    for (_, part) in &mut formula.labelled {
        *part = computed(part, when, lifted);
    }
    if !matches!(formula.name.as_str(), "+" | "-" | "*" | "/") {
        return Term::Formula(Box::new(formula));
    }
    let name = format!("[once-{lifted}]");
    *lifted += 1;
    formula
        .labelled
        .push(("is".into(), Term::Variable(name.clone())));
    when.push(Premise::Formula(formula));
    Term::Variable(name)
}

/// Why a quotient under `unless` by a divisor a premise binds, of a
/// result that is `_` or a variable, is refused: Dialog-DB negates one
/// proposition, which cannot say that a whole zero divides nothing
/// (the maintainer, 2026-12-16: refused, a negation of several premises
/// being for later). Only a rewrite that asks the same is suggested.
/// Of `_`, the negation holds exactly where no quotient exists: where
/// the divisor is a zero, and where the dividend holds no number. Of a dividend and a
/// divisor read as naturals or integers that is the divisor `= 0`, and
/// so it is said. Binding the quotient where it must hold and saying
/// what must not hold of it is not the same: that binding leaves out
/// the rows of a zero, which `unless` keeps. Of a variable there
/// is no rewrite to suggest.
fn unaskable_quotient(by: Option<&Term>, is: Option<&Term>) -> String {
    let divisor = match by {
        Some(Term::Variable(name)) if !crate::syntax::unwritten(name) => format!("?{name}"),
        _ => "the divisor".to_string(),
    };
    let lead = "a quotient inside what must not hold by a divisor a premise binds";
    let why = "Dialog-DB negates one proposition, which cannot say that a zero divides nothing";
    match is {
        Some(Term::Variable(name)) if !crate::syntax::unwritten(name) => format!(
            "{lead}, of a result that is a variable, ?{name}: {why}, and the notation has no \
             form that asks the same, so this form is unsupported"
        ),
        _ => format!(
            "{lead}, of a result that is `_`: {why}. It holds exactly where no quotient \
             exists: where {divisor} is a zero, or where the dividend holds no number. Of a dividend and a divisor read \
             as naturals or integers that is `({divisor} = 0)`"
        ),
    }
}

/// A retraction by pattern, `(retract (s :a _))`: a retraction with no
/// premise whose fact holds `_`, as its entity, a value or its layer, retracts every
/// stored fact it matches. Each field is the write at the top level whose
/// premise reads that field alone, each `_` a variable of its own that no
/// document can name: a read of every field would be a join, matching
/// nothing on an entity that holds one field and not another. The read
/// takes every claim of the field, not the one a read of one value elects,
/// so two claims two replicas made are both retracted. `Ok(None)` for a
/// rule that is no retraction by pattern. A layer that is a variable is a
/// pattern too, `:in _` or `:in ?layer`: the fact is taken back from each
/// layer that holds it. A `_` in an entry of a collection is none: its
/// retraction with its key or value left out is not decided.
///
/// Refused, each until it is decided, since taking it later is additive
/// and refusing it later would break documents: a `_` inside a value, a
/// `_` entity with more than one field (which the split would read as
/// every entity's every field, not the entities holding all of them), and
/// a concept or a derived relation, which holds no stored fact to take.
fn by_pattern(rule: &Rule) -> Result<Option<Vec<Rule>>, Error> {
    let Head::Retract(read) = &rule.head else {
        return Ok(None);
    };
    if !rule.when.is_empty() || !rule.unless.is_empty() {
        return Ok(None);
    }
    // An entry of a collection with its key or value left out is not
    // decided ([`retracted`]): it stays refused.
    if read.fields.iter().any(|field| field.key.is_some()) {
        return Ok(None);
    }
    let entity = read.entity == Term::Blank;
    let values = read
        .fields
        .iter()
        .filter(|field| field.term == Term::Blank)
        .count();
    if !entity && values == 0 && !read.fields.iter().any(in_any_layer) {
        return Ok(None);
    }
    if read.written.is_some()
        || read
            .fields
            .iter()
            .any(|field| field.attribute.starts_with("concept."))
    {
        return Err(Error::Refused(format!(
            "{} is derived, and a retract by pattern takes back stored facts: retract what it \
             is derived from",
            read.written.as_deref().unwrap_or(&read.domain)
        )));
    }
    if let Some(field) = read.fields.iter().find(|field| blank_within(&field.term)) {
        return Err(Error::Refused(format!(
            "a `_` inside the value of {} is no pattern a retract takes: write the value whole, \
             or `_` for all of it",
            field.attribute
        )));
    }
    if entity && read.fields.len() > 1 {
        return Err(Error::Refused(format!(
            "a retract of {} with `_` as its entity names more than one field, and whether it \
             takes each field of every entity or the fields of the entities holding all of them \
             is not decided: retract each field on its own",
            read.domain
        )));
    }
    let mut read = read.clone();
    let mut named = 0;
    let mut name = |term: &mut Term| {
        if *term == Term::Blank {
            *term = Term::Variable(format!("[retract-{named}]"));
            named += 1;
        }
    };
    name(&mut read.entity);
    for field in &mut read.fields {
        name(&mut field.term);
    }
    Ok(Some(
        read.fields
            .iter()
            .map(|field| {
                let only = Read {
                    fields: vec![field.clone()],
                    ..read.clone()
                };
                let mut every = only.clone();
                for field in &mut every.fields {
                    field.cardinality = Some("many".into());
                    field.pick = None;
                }
                Rule {
                    description: rule.description.clone(),
                    once: true,
                    head: Head::Retract(only),
                    when: vec![Premise::Read(every)],
                    unless: Vec::new(),
                }
            })
            .collect(),
    ))
}

/// Whether the layer of `field`, in a write with no premise, is any: nothing
/// binds a variable there.
fn in_any_layer(field: &Field) -> bool {
    matches!(field.layer, Some(Term::Variable(_)))
}

/// Whether `read` is a retract's pattern: `_` as its entity, as the
/// whole of a value or as its layer, outside an entry of a collection.
fn patterned(read: &Read) -> bool {
    read.entity == Term::Blank
        || read
            .fields
            .iter()
            .any(|field| field.key.is_none() && in_any_layer(field))
        || read
            .fields
            .iter()
            .any(|field| field.key.is_none() && field.term == Term::Blank)
}

/// Whether `term` holds a `_` inside it: in a record, a list or a formula
/// it is the value of, not as the whole of it.
fn blank_within(term: &Term) -> bool {
    match term {
        Term::Struct(tree) => holds_blank(tree),
        Term::Formula(formula) => formula
            .subject
            .iter()
            .chain(formula.labelled.iter().map(|(_, term)| term))
            .any(|term| *term == Term::Blank || blank_within(term)),
        _ => false,
    }
}

/// Whether `tree` holds `_` anywhere.
fn holds_blank(tree: &Syntax) -> bool {
    match tree {
        Syntax::Blank => true,
        Syntax::Application(..) if tree.applies() == Some(QUOTE) => false,
        Syntax::Application(operator, operand) => {
            holds_blank(operator)
                || operand.items.iter().any(holds_blank)
                || operand.terms.values().any(holds_blank)
        }
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| holds_blank(key) || holds_blank(value)),
        Syntax::Tuple(items) => items.iter().any(holds_blank),
        _ => false,
    }
}

/// A retraction at the top level by pattern. It runs once: what the pattern
/// matches is a query, and each match is retracted.
fn once(rule: &Rule, form: &Syntax) -> Result<Step, Error> {
    let Head::Retract(read) = &rule.head else {
        return Err(Error::Refused(format!(
            "{form} is not a retraction, and only one by pattern takes premises at the top level"
        )));
    };
    // A formula the head computes is computed by the premises, as a rule
    // computes one among its premises: it is lifted out of the head into
    // a premise whose `is:` is a variable of its own, which the head
    // writes. The query binds it, so each match writes its value.
    let mut rule = rule.clone();
    let mut read = read.clone();
    let mut lifted = 0;
    for field in &mut read.fields {
        field.term = computed(&field.term, &mut rule.when, &mut lifted);
    }
    let rule = &rule;
    let read = &read;
    let bound = rule.bound();
    let mut held = Vec::new();
    variables(&read.entity, &mut held);
    for field in &read.fields {
        variables(&field.term, &mut held);
        if let Some((key, _)) = &field.key {
            variables(key, &mut held);
        }
        if let Some(layer) = &field.layer {
            variables(layer, &mut held);
        }
    }
    if let Some(name) = held.iter().find(|name| !bound.contains(*name)) {
        return Err(Error::Refused(format!(
            "every variable in a write with premises is bound by it, and ?{name} is not"
        )));
    }
    whole(read, &bound)?;
    let entity = match &read.entity {
        Term::Variable(_) => read.entity.clone(),
        _ => Term::Entity("once:write".into()),
    };
    let fields = held
        .iter()
        .filter(|name| entity != Term::Variable((*name).clone()))
        .map(|name| Field {
            label: name.clone(),
            attribute: format!("{ONCE_WRITE}/{name}"),
            term: Term::Variable(name.clone()),
            kind: None,
            pick: None,
            cardinality: None,
            listed: Vec::new(),
            only: None,
            deduced: None,
            layer: None,
            key: None,
            optional: false,
        })
        .collect();
    let row = Read {
        domain: ONCE_WRITE.into(),
        written: None,
        entity,
        fields,
    };
    let site = site(form);
    let Step::Query(query) = report(rule, &row, &site, For::Answers)? else {
        return Err(Error::Refused(format!(
            "{form} matches nothing a query can say"
        )));
    };
    if let Some(name) = query.asks() {
        return Err(Error::Refused(format!(
            "({name} …) is asked in a `query` alone: a write's premises are a rule"
        )));
    }
    Ok(Step::Write(Box::new(Write {
        query: *query,
        head: read.clone(),
    })))
}

/// Where a part of a reported row comes from.
#[derive(Debug, Clone)]
enum Slot {
    /// The row says this, whatever matched.
    Is(Syntax),
    /// The row says what this variable was bound to.
    Bound(String),
    /// The row says the value this pattern is, with what its variables
    /// were bound to.
    Built(Pattern),
    /// The row says what the record this variable was bound to holds
    /// under this key.
    Field(String, String),
}

/// What the record `record` was bound to in `conclusion` holds under
/// `key`.
fn within(conclusion: &ConceptConclusion, record: &str, key: &str) -> Result<Value, Error> {
    let value = conclusion
        .source()
        .lookup(&Variable::<Any>::var(record))
        .and_then(|binding| binding.content())
        .map_err(|error| Error::Refused(format!("a match binds no {record}: {error}")))?;
    let entries = crate::data::entries(&value)?.ok_or_else(|| {
        Error::Refused(format!(
            "{record} was bound to {value:?}, which is no record"
        ))
    })?;
    crate::data::field(&entries, key)
        .cloned()
        .ok_or_else(|| Error::Refused(format!("the record {record} holds no {key}")))
}

/// A query: what to select, and how a match reads as a row.
///
/// Plumbing: an embedder applies a document with [`stage`](crate::stage)
/// and [`answer`](crate::answer), and should prefer them over this.
#[derive(Debug, Clone)]
pub struct Query {
    /// The rule deriving the report, when the premises are more than
    /// one read. It is laid over the branch for this query alone.
    pub rule: Option<DeductiveRule>,
    /// The rules of the folds the premises name, `(?b :board/score* ?s)
    /// (?n = (count ?s))` (`crate::phase::fold`):
    /// laid over the branch for this query alone, as [`rule`](Self::rule)
    /// is.
    pub laid: Vec<DeductiveRule>,
    /// What to select.
    pub select: ConceptQuery,
    /// The relation a row is answered as: a derived attribute by the name
    /// it was written by.
    domain: String,
    entity: Slot,
    /// Each field's name, what its key is where it is an entry of a
    /// collection, and its value.
    fields: Vec<(String, Option<Slot>, Slot)>,
    /// The relation the rule derives and the whole of the site it is
    /// named after, where it derives one: two sites of one name would
    /// derive into one relation.
    pub(crate) derives: Option<(String, String)>,
    /// The query asked in place of [`rule`](Self::rule) and
    /// [`select`](Self::select), where the premises ask a formula whose
    /// code is the notation's ([`crate::supplied`]), which no rule may
    /// hold: its rows are read through the slots of its fields
    /// ([`Asked`]).
    /// `select` is then the query of the relation a rule would have
    /// derived, and is not asked.
    pub(crate) asked: Option<Asked>,

    /// Each derived relation the form it came of names, by Dialog-DB's
    /// name for it, with the name it was written by: what is said of
    /// this query's reads is said in the author's terms.
    pub(crate) names: BTreeMap<String, String>,

    /// The premises this query's rows come from, asked with no rule:
    /// [`premised`](Self::premised).
    premises: Vec<DialogPremise>,
    /// Each variable of the form the query was compiled from, with the
    /// variable the premises bind it as.
    variables: BTreeMap<String, String>,
    /// Each relation the select's fact was written with and the value
    /// written for it, `todo/text` and `?x` of `(todo:9
    /// :todo/text ?x)`: a row is said as the fact an author could write
    /// back, `(todo:9 :todo/text "x")`. Empty for a select that reports
    /// no fact.
    pub(crate) said: Vec<(String, Syntax)>,
    /// What the select says an answer is, `{:name ?name}`, filled from each
    /// row ([`crate::phase::answer`]).
    pub(crate) answer: Option<Syntax>,
    /// The relations of a query that concludes several facts, in the order its
    /// rows number them ([`crate::phase::query`]). Empty for any other.
    pub(crate) several: Vec<String>,
    /// The rules that build what it reads, where this program defined them.
    /// What it answers comes of the rules the store holds: these only tell
    /// what those will read, so it is asked for beside them and not after.
    #[cfg_attr(not(feature = "repository"), allow(dead_code))]
    pub(crate) known: Vec<DeductiveRule>,
}

/// What `Query::premised` gives: the premises a query's rows come from,
/// the variable they bind each of the form's variables as, and the
/// variable the entity is.
pub type Premised = (Vec<DialogPremise>, BTreeMap<String, String>, Option<String>);

/// A query asked with no rule, as one asking a formula whose code is the
/// notation's is.
#[derive(Debug, Clone)]
pub(crate) struct Asked {
    /// The query. Read by the repository driver alone (`live`).
    #[cfg_attr(not(feature = "repository"), allow(dead_code))]
    pub(crate) query: PremiseQuery,
    /// The first such formula it asks, to say where a form that cannot
    /// hold it is refused.
    pub(crate) formula: &'static str,
    /// The premises the query is asked with.
    premises: Vec<DialogPremise>,
}

impl Query {
    /// Every rule laid over the branch for this query: the folds its
    /// premises read, then the rule deriving its report. Borrowed where
    /// no fold is laid, as for nearly every query.
    pub fn rules(&self) -> std::borrow::Cow<'_, [DeductiveRule]> {
        match self.laid.is_empty() {
            true => std::borrow::Cow::Borrowed(self.rule.as_slice()),
            false => self.laid.iter().chain(&self.rule).cloned().collect(),
        }
    }
}

#[cfg(feature = "repository")]
impl Query {
    /// The one query that answers what any of `queries` does, each row
    /// once: selects of one pattern, which differ in their premises. Every
    /// one of them derives its rows by a rule, so the rules of all are made
    /// to derive one relation, which is read once, as a concept defined
    /// several times is.
    ///
    /// The relation is named by the sites of all: one of `queries` asked on
    /// its own beside this one, on the overlay of the same branch, derives a
    /// relation of its own.
    pub(crate) fn either(mut queries: Vec<Query>) -> Result<Query, Error> {
        let unlike = || {
            Error::Unsupported(
                "a query has a premise that means either of several forms, and with one of \
                 them its rows come from no rule: ask for each in a query of its own, or \
                 read the premise in a rule and ask for what it concludes"
                    .into(),
            )
        };
        if let Some(formula) = queries.iter().find_map(Query::asks) {
            return Err(Error::Unsupported(format!(
                "a query that asks `{formula}` has a premise that means either of several \
                 forms, and no rule may hold the formula: ask for each in a query of its own"
            )));
        }
        let mut sites: Vec<String> = Vec::new();
        for query in &queries {
            let (_, site) = query.derives.as_ref().ok_or_else(unlike)?;
            sites.push(site.clone());
        }
        sites.sort();
        sites.dedup();
        let site = Value::String(sites.join(" ")).reference().to_string();
        let short: String = site.chars().take(site_length()).collect();
        let relation = format!("{REPORTED}{short}");
        let mut one = None::<Query>;
        for mut query in queries.drain(..) {
            let rule = query.rule.take().ok_or_else(unlike)?;
            let (from, _) = query.derives.take().ok_or_else(unlike)?;
            let mut descriptor = rule.descriptor();
            descriptor.deduce = redomained(&descriptor.deduce, &from, &relation)?;
            let rule = descriptor
                .compile()
                .map_err(|error| refused("the rule", error))?;
            match &mut one {
                None => {
                    query.select.predicate = redomained(&query.select.predicate, &from, &relation)?;
                    query.derives = Some((relation.clone(), site.clone()));
                    query.rule = Some(rule);
                    one = Some(query);
                }
                Some(one) => {
                    for laid in query.laid.into_iter().chain([rule]) {
                        if !one.laid.iter().any(|held| held.this() == laid.this()) {
                            one.laid.push(laid);
                        }
                    }
                }
            }
        }
        one.ok_or_else(unlike)
    }
}

/// `concept` with its attributes of the domain `from` in the domain `to`.
#[cfg(feature = "repository")]
fn redomained(
    concept: &dialog_query::ConceptDescriptor,
    from: &str,
    to: &str,
) -> Result<dialog_query::ConceptDescriptor, Error> {
    let failed = |error| refused("the query", error);
    let text = serde_json::to_string(concept).map_err(failed)?;
    let text = text.replace(&format!("\"{from}/"), &format!("\"{to}/"));
    serde_json::from_str(&text).map_err(failed)
}

impl Query {
    /// The facts its premises ask the store for, whatever the others
    /// answer: each relation read, and each entry of a collection whose key the
    /// form writes out, of the entity and with the value it gives where it
    /// gives one.
    #[cfg(feature = "repository")]
    pub(crate) fn scans(&self) -> impl Iterator<Item = AttributeQueryAll> + '_ {
        let own = self.premises.iter().filter_map(|premise| match premise {
            DialogPremise::Assert(read @ Proposition::Concept(_)) => Some(read),
            _ => None,
        });
        let own = own.filter(|read| !reads_a_query(read));
        let own = own.flat_map(|read| facts_of(read, None));
        let concluding = self.concluding().into_iter();
        own.chain(concluding.flat_map(|read| facts_of(&read, None)))
    }

    /// What the rules read that conclude what a query answers, `(query (deduce
    /// FACT) premise…)`. They are laid over the read of it, and are as known
    /// as its own premises are.
    #[cfg(feature = "repository")]
    fn concluding(&self) -> Vec<Proposition> {
        let concludes = |rule: &&DeductiveRule| {
            let mut concluded = rule.concluded().into_iter();
            concluded.any(|field| is_queried(&field.the().to_string()))
        };
        let rules = self.laid.iter().filter(concludes);
        // What a gather reads stands in a step of the rule that gathers.
        let all = rules.flat_map(|rule| std::iter::once(rule).chain(rule.steps()));
        all.flat_map(|rule| rule.descriptor().when).collect()
    }

    /// The facts the rules it [knows](Self::known) ask the store for, of the
    /// entity asked about where it is given.
    #[cfg(feature = "repository")]
    pub(crate) fn scans_through(&self) -> impl Iterator<Item = AttributeQueryAll> + '_ {
        let subject = match self.known.is_empty() {
            true => None,
            false => self.scans().find_map(|read| match read.of() {
                dialog_query::Term::Constant(Value::Entity(of)) => Some(of.clone()),
                _ => None,
            }),
        };
        self.known.iter().flat_map(move |rule| {
            let when = rule.descriptor().when;
            let read = when
                .iter()
                .flat_map(|read| facts_of(read, subject.as_ref()));
            read.collect::<Vec<_>>()
        })
    }

    /// The relations the rules it [knows](Self::known) conclude and read: the
    /// store is asked for the rules of each.
    #[cfg(feature = "repository")]
    pub(crate) fn looked_up(&self) -> impl Iterator<Item = Relation> + '_ {
        let relations = self.known.iter().flat_map(|rule| {
            let heads = rule.concluded().into_iter();
            let heads = heads.filter_map(|field| field.the().to_string().parse().ok());
            let when = rule.descriptor().when;
            let read = when.iter().flat_map(|read| facts_of(read, None));
            let read = read.filter_map(|fact| match fact.the() {
                dialog_query::Term::Constant(Value::Symbol(the)) => Some(the.clone()),
                _ => None,
            });
            heads.chain(read).collect::<Vec<Relation>>()
        });
        relations.collect::<BTreeSet<_>>().into_iter()
    }
}

/// Whether `relation` is one a query concludes, `(query (deduce FACT) …)`.
#[cfg(feature = "repository")]
fn is_queried(relation: &str) -> bool {
    let rest = relation.strip_prefix(dialog_query::notation::QUERIED);
    rest.is_some_and(|rest| rest.starts_with('.'))
}

/// Whether `read` reads what a query concludes.
#[cfg(feature = "repository")]
fn reads_a_query(read: &Proposition) -> bool {
    match read {
        Proposition::Concept(read) => {
            let mut fields = read.predicate.with().iter();
            fields.any(|(_, field)| is_queried(&field.the().to_string()))
        }
        _ => false,
    }
}

/// The facts `read` asks the store for, `subject` in the place of the
/// variable a rule's own entity is, where it is known.
#[cfg(feature = "repository")]
fn facts_of(read: &Proposition, subject: Option<&Entity>) -> Vec<AttributeQueryAll> {
    let of = |term: Option<&dialog_query::Term<Entity>>, name: Option<&str>| match (term, subject) {
        (Some(term @ dialog_query::Term::Constant(_)), _) => term.clone(),
        (_, Some(subject)) if name == Some("this") => dialog_query::Term::from(subject.clone()),
        _ => dialog_query::Term::var("of"),
    };
    let fact = |the, of, is| AttributeQueryAll::new(the, of, is, dialog_query::Term::var("cause"));
    match read {
        Proposition::Attribute(read) => {
            let named = matches!(read.the(), dialog_query::Term::Constant(_));
            let is = match read.is() {
                is @ dialog_query::Term::Constant(_) => is.clone(),
                _ => dialog_query::Term::var("is"),
            };
            let of = of(Some(read.of()), read.of().name());
            named
                .then(|| fact(read.the().clone(), of, is))
                .into_iter()
                .collect()
        }
        // What a rule reads by a record's fields, or one entry of a collection.
        Proposition::Shaped(shaped) => {
            let Shaped::Read(read) = &**shaped else {
                return Vec::new();
            };
            let the = match (&read.the, &read.key) {
                (Selected::Relation(the @ dialog_query::Term::Constant(_)), None) => {
                    Some(the.clone())
                }
                (
                    Selected::Collection(dialog_query::The::Collection { domain, .. }),
                    Some(dialog_query::Term::Constant(Value::String(key))),
                ) => format!("{domain}/{key}")
                    .parse::<dialog_query::Relation>()
                    .ok()
                    .map(dialog_query::Term::from),
                _ => None,
            };
            let of = of(Some(&read.of), read.of.name());
            let is = match &read.is {
                Pattern::Term(is @ dialog_query::Term::Constant(_)) => is.clone(),
                _ => dialog_query::Term::var("is"),
            };
            the.map(|the| fact(the, of, is)).into_iter().collect()
        }
        Proposition::Concept(read) => {
            let given = |name: &str| match read.terms.get(name) {
                Some(dialog_query::Term::Constant(value)) => Some(value.clone()),
                _ => None,
            };
            let constant = match given("this") {
                Some(Value::Entity(of)) => Some(dialog_query::Term::from(of)),
                _ => None,
            };
            let this = read.terms.get("this").and_then(|term| term.name());
            let of = of(constant.as_ref(), this);
            let fields = read.predicate.with().iter();
            fields
                .filter_map(|(name, field)| {
                    let is = given(name).map(dialog_query::Term::Constant);
                    let the = match read.entry_named(name, field) {
                        Some(entry) => dialog_query::Relation::from(entry),
                        None => field.the().to_string().parse().ok()?,
                    };
                    Some(fact(
                        dialog_query::Term::from(the),
                        of.clone(),
                        is.unwrap_or_else(|| dialog_query::Term::var("is")),
                    ))
                })
                .collect()
        }
        _ => Vec::new(),
    }
}

impl Query {
    /// Keep the rules of `shapes` that build what it reads, and what those
    /// read: [`known`](Self::known).
    #[cfg(feature = "repository")]
    pub(crate) fn know(&mut self, shapes: &BTreeMap<String, crate::view::shape::Shaped>) {
        fn read(premise: &Proposition) -> Vec<String> {
            let facts = facts_of(premise, None).into_iter();
            let read = facts.filter_map(|fact| match fact.the() {
                dialog_query::Term::Constant(Value::Symbol(the)) => Some(the.to_string()),
                _ => None,
            });
            read.collect()
        }
        if shapes.is_empty() {
            return;
        }
        let asserted = self.premises.iter().filter_map(|premise| match premise {
            DialogPremise::Assert(premise) => Some(premise),
            _ => None,
        });
        let concluding = self.concluding();
        let mut open: Vec<String> = asserted.chain(&concluding).flat_map(read).collect();
        let mut seen = BTreeSet::new();
        while let Some(relation) = open.pop() {
            let Some(shaped) = shapes.get(&relation) else {
                continue;
            };
            if seen.insert(relation) {
                for rule in &shaped.stored {
                    open.extend(rule.descriptor().when.iter().flat_map(read));
                    self.known.push(rule.rule.clone());
                }
            }
        }
    }

    /// Answer a report of a fold's relation as the relation folded, by
    /// `folded` ([`crate::phase::Relations::folded`]): `(app.board {:of
    /// b:1 :score 2})`, not the name the notation keeps the fold under.
    pub(crate) fn answer_folds(&mut self, folded: &BTreeMap<String, (String, String)>) {
        if let Some((domain, name)) = folded.get(&self.domain) {
            self.domain = domain.clone();
            if let [(label, _, _)] = self.fields.as_mut_slice() {
                *label = name.clone();
            }
        }
    }

    /// The field names of the select's answer that a row may have
    /// absent: each field of the relation it reads that the relation
    /// holds optionally, `{:is (option ?x)}`, in the order of their
    /// names. What a reader of the plan sees of a member that can be
    /// absent.
    pub fn optional(&self) -> Vec<String> {
        let mut optional: Vec<String> = self
            .select
            .predicate
            .with()
            .iter()
            .filter(|(_, field)| field.is_optional())
            .map(|(name, _)| name.to_string())
            .collect();
        optional.sort();
        optional
    }
}

#[cfg(feature = "repository")]
impl Query {
    /// What a read of this query left out, said in the author's terms:
    /// the relation the rule concludes by the name it was written with,
    /// never its `on:` index.
    pub(crate) fn said(&self, left_out: &crate::LeftOut) -> String {
        said(left_out, &self.names)
    }
}

/// What a read left out, said with `names`, the names its form wrote
/// for the derived relations it holds.
#[cfg(feature = "repository")]
pub(crate) fn said(left_out: &crate::LeftOut, names: &BTreeMap<String, String>) -> String {
    {
        let said = match left_out {
            crate::LeftOut::Rule {
                concludes,
                reason,
                laid,
                ..
            } => {
                let concludes = concludes.to_string();
                let relation = concludes.strip_prefix("on:").unwrap_or(&concludes);
                // A relation of the notation's own that only the rules it
                // lays for a select conclude: a rule stored on the branch
                // concluding it, a peer's, is said as what it is to the
                // author, a rule concluding this select's own report,
                // never by the name the notation gave the report.
                if dialog_query::notation::is_laid_only(relation) {
                    return "a rule stored on this branch concludes this read's own report, \
                            which only the rules the notation lays for the read conclude: it \
                            was left out of this read and answers nothing, and \
                            `dialog.rule/invalid` reports it"
                        .to_string();
                }
                let relation = match relation.rsplit_once('/') {
                    Some((domain, "_position")) => format!("the positions of `{domain}`"),
                    Some((domain, "_symbol")) => format!("the names of `{domain}`"),
                    _ => format!("`{relation}`"),
                };
                // Left out for concluding, beside what the read asks for,
                // a relation only the notation lays: the store's reason
                // names that relation by the notation's own name, and is
                // said in the author's terms in its place.
                if *laid {
                    return format!(
                        "a rule concluding {relation} was left out of this read, so it may \
                         answer differently: it also concludes a relation the notation keeps for \
                         its own reads, which no rule stored on a branch may conclude, and \
                         `dialog.rule/invalid` reports it"
                    );
                }
                format!(
                    "a rule concluding {relation} was left out of this read, so it may answer \
                     differently: {}",
                    unindexed(reason)
                )
            }
            crate::LeftOut::Other(said) => format!(
                "this read left something out, so it may answer differently: {}",
                unindexed(said)
            ),
        };
        unnamed(&crate::syntax::told_with(&said, names))
    }
}

/// `text`, a warning the notation gives an author, with every name under
/// its own namespace that is left in it once the names the author wrote
/// are put back (a store's reason may name one) said as what it is to the
/// author: no warning quotes a name the notation gave a relation of its
/// own. A name is one by whole segment, `dialog.n.f.…/count`, never
/// `dialog.name`.
#[cfg(feature = "repository")]
fn unnamed(text: &str) -> String {
    const SAID: &str = "a relation the notation keeps for itself";
    let namespace = dialog_query::notation::NAMESPACE;
    let named = |c: char| c.is_alphanumeric() || ".-_/*".contains(c);
    let mut said = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(namespace) {
        let tail = &rest[at..];
        let end = tail.find(|c: char| !named(c)).unwrap_or(tail.len());
        let name = &tail[..end];
        let before = rest[..at].chars().next_back();
        let ours = !before.is_some_and(named)
            && (name == namespace
                || name.starts_with(&format!("{namespace}."))
                || name.starts_with(&format!("{namespace}/")));
        said.push_str(&rest[..at]);
        match ours {
            true => {
                // Quoted by its name, `dialog.n.…`, the quotes go with it.
                if said.ends_with('`') && tail[end..].starts_with('`') {
                    said.pop();
                    said.push_str(SAID);
                    rest = &tail[end + 1..];
                } else {
                    said.push_str(SAID);
                    rest = &tail[end..];
                }
            }
            false => {
                said.push_str(&tail[..end.max(1)]);
                rest = &tail[end.max(1)..];
            }
        }
    }
    said.push_str(rest);
    said
}

/// `text` with each `on:` index entity it names said as the relation it
/// indexes: `on:xyz.todo/title` as `xyz.todo/title`. Only a word that
/// begins with `on:` is one, so `reason:` stays as it is.
#[cfg(feature = "repository")]
fn unindexed(text: &str) -> String {
    let mut said = String::with_capacity(text.len());
    let mut rest = text;
    let mut at_word = true;
    while let Some(c) = rest.chars().next() {
        if at_word && rest.starts_with("on:") {
            rest = &rest[3..];
            at_word = false;
            continue;
        }
        said.push(c);
        at_word = c.is_whitespace() || "`([{,".contains(c);
        rest = &rest[c.len_utf8()..];
    }
    said
}

impl Step {
    /// Give each query this step holds the names its form wrote.
    fn name_reads(&mut self, names: &BTreeMap<String, String>) {
        match self {
            Step::Query(query) => query.names = names.clone(),
            Step::Write(write) => write.query.names = names.clone(),
            _ => {}
        }
    }

    /// The relations the step's rules derive, each with the whole of the
    /// site it is named after.
    pub(crate) fn derives(&self) -> Vec<(String, String)> {
        let queries: Vec<&Query> = match self {
            Step::Query(query) => vec![query],
            Step::Write(write) => vec![&write.query],
            _ => Vec::new(),
        };
        queries
            .into_iter()
            .filter_map(|query| query.derives.clone())
            .collect()
    }
}

impl Query {
    /// A match, as each field the query reports, by its field name, and the
    /// value it was bound to. A field that is an entry of a collection
    /// is said under its field name, not its key.
    pub fn values(&self, conclusion: &ConceptConclusion) -> Result<BTreeMap<String, Value>, Error> {
        let value = |slot: &Slot| match slot {
            Slot::Bound(name) if absent(conclusion, name) => Ok(None),
            slot => self.value(conclusion, slot).map(Some),
        };
        let mut values = BTreeMap::new();
        for (label, _, slot) in &self.fields {
            if let Some(value) = value(slot)? {
                values.insert(label.clone(), value);
            }
        }
        Ok(values)
    }

    /// What `slot` is bound to in `conclusion`.
    fn value(&self, conclusion: &ConceptConclusion, slot: &Slot) -> Result<Value, Error> {
        match slot {
            Slot::Is(Syntax::Constant(value)) => Ok(value.clone()),
            Slot::Is(other) => Err(Error::Refused(format!("{other} is not a value"))),
            Slot::Bound(name) => conclusion
                .source()
                .lookup(&Variable::<Any>::var(name.as_str()))
                .and_then(|binding| binding.content())
                .map_err(|error| Error::Refused(format!("a match binds no {name}: {error}"))),
            Slot::Built(pattern) => pattern
                .build(conclusion.source())
                .ok_or_else(|| Error::Refused("a match leaves a part of a struct unbound".into())),
            Slot::Field(record, key) => within(conclusion, record, key),
        }
    }

    /// The formula whose code is the notation's the query asks, where it
    /// asks one.
    pub(crate) fn asks(&self) -> Option<&'static str> {
        self.asked.as_ref().map(|asked| asked.formula)
    }

    /// The premises this query's rows come from, asked with no rule, and
    /// the variable they bind each variable of the form it was compiled
    /// from as (`t` as `this`, `title` as `c0`). What [`report`] made of
    /// the form: the one read a direct select reads, or the rule's
    /// `when`, the patterns its head binds, the formulas it asks and its
    /// `unless` as negations. A view lowers onto these, never onto the
    /// rule read back. Third, the variable of the premises the entity a
    /// row is about is, to ask them with as `this`; `None` where the
    /// query's entity is a constant, or where a select says its answers
    /// with a record or a list, which are about no entity.
    #[cfg(feature = "inspect")]
    pub fn premised(&self) -> Premised {
        self.premised_by()
    }

    /// See the `inspect` build's `premised`.
    #[cfg(not(feature = "inspect"))]
    #[allow(dead_code)]
    pub(crate) fn premised(&self) -> Premised {
        self.premised_by()
    }

    fn premised_by(&self) -> Premised {
        let entity = match &self.entity {
            Slot::Bound(name) => Some(name.clone()),
            Slot::Is(_) | Slot::Built(_) | Slot::Field(..) => None,
        };
        (self.premises.clone(), self.variables.clone(), entity)
    }

    /// Each field's name, and its key's, with the variable of the
    /// premises its value is: what a row of [`premised`](Self::premised)
    /// is read by. A constant or a built struct is no column.
    #[cfg(feature = "inspect")]
    pub fn columns(&self) -> Vec<(String, String)> {
        let column = |slot: &Slot| match slot {
            Slot::Bound(name) | Slot::Field(_, name) => Some(name.clone()),
            Slot::Is(_) | Slot::Built(_) => None,
        };
        self.fields
            .iter()
            .flat_map(|(label, key, slot)| {
                let key = key
                    .as_ref()
                    .and_then(column)
                    .map(|name| (format!("{label}/key"), name));
                key.into_iter()
                    .chain(column(slot).map(|name| (label.clone(), name)))
            })
            .collect()
    }

    /// The query asked in place of a rule, where it asks a formula whose
    /// code is the notation's.
    #[cfg(feature = "inspect")]
    pub fn asked_query(&self) -> Option<&PremiseQuery> {
        self.asked.as_ref().map(|asked| &asked.query)
    }

    /// What `slot` is in a row of [`asked`](Self::asked): the entity the
    /// row carries, or the value of the variable the slot is bound to.
    #[cfg(feature = "repository")]
    fn asked_value(row: &PremiseRow, slot: &Slot) -> Result<Value, Error> {
        match slot {
            Slot::Is(Syntax::Constant(value)) => Ok(value.clone()),
            Slot::Is(other) => Err(Error::Refused(format!("{other} is not a value"))),
            Slot::Bound(name) if name == "this" => row
                .entity()
                .map(|entity| Value::Entity(entity.clone()))
                .ok_or_else(|| Error::Refused("a match binds no entity".into())),
            Slot::Bound(name) => row
                .get(name)
                .cloned()
                .ok_or_else(|| Error::Refused(format!("a match binds no {name}"))),
            Slot::Built(_) | Slot::Field(..) => Err(Error::Unsupported(
                "a part of a struct in a query asking a formula whose code is the notation's"
                    .into(),
            )),
        }
    }

    /// The values of a row of [`asked`](Self::asked): each field's, from
    /// the variable its slot is bound to.
    /// An inspecting host's alone: nothing of the crate reads a row's
    /// fields so.
    #[cfg(all(feature = "inspect", feature = "repository"))]
    pub fn asked_values(&self, row: &PremiseRow) -> Result<BTreeMap<String, Value>, Error> {
        self.fields
            .iter()
            .map(|(label, _, slot)| Ok((label.clone(), Self::asked_value(row, slot)?)))
            .collect()
    }

    /// A row of [`asked`](Self::asked), as the head the query reports
    /// with its variables replaced by what they were bound to.
    #[cfg(feature = "repository")]
    pub(crate) fn asked_row(&self, row: &PremiseRow) -> Result<Syntax, Error> {
        self.reported(|slot: &Slot| match slot {
            Slot::Is(form) => Ok(Some(form.clone())),
            slot => Self::asked_value(row, slot).map(|value| Some(written(&value))),
        })
    }

    /// The rows of [`asked`](Self::asked), each once as it is reported
    /// ([`asked_row`](Self::asked_row)), as a read reports a fact once
    /// however many ways its premises hold.
    #[cfg(feature = "repository")]
    pub(crate) fn asked_rows<'r>(
        &self,
        rows: impl IntoIterator<Item = &'r PremiseRow>,
    ) -> Result<Vec<Syntax>, Error> {
        let mut seen = BTreeSet::new();
        let mut reported = Vec::new();
        for row in rows {
            let row = self.asked_row(row)?;
            if seen.insert(row.to_string()) {
                reported.push(row);
            }
        }
        Ok(reported)
    }

    /// The variable the select binds a field to, by the field's name,
    /// where the field is what a variable was bound to.
    pub fn bound(&self, label: &str) -> Option<&str> {
        self.fields.iter().find_map(|(field, _, slot)| match slot {
            Slot::Bound(name) if field == label => Some(name.as_str()),
            _ => None,
        })
    }

    /// The field name of the field that is the entity a row is reported
    /// under, where one is.
    pub fn about(&self) -> Option<&str> {
        let Slot::Bound(entity) = &self.entity else {
            return None;
        };
        self.fields.iter().find_map(|(field, _, slot)| match slot {
            Slot::Bound(name) if name == entity => Some(field.as_str()),
            _ => None,
        })
    }

    /// What to select with the variable of each field `labels` names
    /// renamed to the name beside it, and every other variable
    /// `{prefix}` and its name, so that the rows of two queries join on
    /// those fields alone. `None` where a field named is not what a
    /// variable was bound to.
    pub fn renamed(&self, labels: &[(String, String)], prefix: &str) -> Option<ConceptQuery> {
        let mut names = BTreeMap::new();
        for (label, name) in labels {
            names.insert(self.bound(label)?.to_string(), name.clone());
        }
        fn rename(json: &mut Json, names: &BTreeMap<String, String>, prefix: &str) {
            match json {
                Json::Object(object) => {
                    if let Some(Json::Object(variable)) = object.get_mut("?")
                        && let Some(Json::String(name)) = variable.get_mut("name")
                    {
                        *name = names
                            .get(name.as_str())
                            .cloned()
                            .unwrap_or_else(|| format!("{prefix}{name}"));
                        return;
                    }
                    for value in object.values_mut() {
                        rename(value, names, prefix);
                    }
                }
                Json::Array(items) => {
                    for item in items {
                        rename(item, names, prefix);
                    }
                }
                _ => {}
            }
        }
        // Kept as `None`: a query serializes to JSON whose keys are text,
        // and renaming changes only variable names, so neither step
        // fails but by a bug, and `None` is a fold not lowered, which is
        // asked in memory and answers the same.
        let mut select = serde_json::to_value(&self.select).ok()?;
        rename(&mut select, &names, prefix);
        serde_json::from_value(select).ok()
    }

    /// A match, as the head the query reports with its variables
    /// replaced by what they were bound to. A select that reports a fact
    /// is answered as the fact an author could write back, its relation
    /// as written: `(todo:1 :todo/item {:list list:home :state :open})`,
    /// a record's keys in the order of their words, those alone that a record
    /// in the question names; an entry of a collection as its key and value,
    /// `(n:1 :notebook/at* {"a" b:1})`.
    pub fn row(&self, conclusion: &ConceptConclusion) -> Result<Syntax, Error> {
        let fill = |slot: &Slot| match slot {
            Slot::Bound(name) if absent(conclusion, name) => Ok(None),
            slot => self.form(conclusion, slot).map(Some),
        };
        self.reported(fill)
    }

    /// The rows `conclusions` are ([`row`](Self::row)), each once: two that
    /// differ in nothing the question names are one answer.
    #[cfg(feature = "repository")]
    pub(crate) fn rows<'c>(
        &self,
        conclusions: impl IntoIterator<Item = &'c ConceptConclusion>,
    ) -> Result<Vec<Syntax>, Error> {
        let rows = conclusions.into_iter().map(|row| self.row(row));
        if !self.asks_in_part() {
            return rows.collect();
        }
        let mut seen = BTreeSet::new();
        let mut reported = Vec::new();
        for row in rows {
            let row = row?;
            if seen.insert(row.to_string()) {
                reported.push(row);
            }
        }
        Ok(reported)
    }

    /// Whether its rows may show less than what it read
    /// ([`crate::phase::answer::asked`]).
    #[cfg(feature = "repository")]
    pub(crate) fn asks_in_part(&self) -> bool {
        let mut said = self.said.iter();
        said.any(|(_, written)| crate::phase::answer::asks_in_part(written))
    }

    /// Answer with `facts`, what a rule asked once concludes, `(query (deduce
    /// FACT) premise…)`, each row as what one of them is there.
    pub(crate) fn shows(&mut self, facts: &[&Syntax]) {
        if let ([fact], true) = (facts, self.asked.is_some()) {
            self.answer = Some((*fact).clone());
            return;
        }
        let mut names: Vec<String> = Vec::new();
        for fact in facts {
            let relation = crate::phase::fact_parts(fact);
            let name = relation.and_then(|(_, relation, _)| Some(relation.as_label()?.to_string()));
            let bare = |name: &str| name.trim_end_matches('*').to_string();
            names.extend(name.filter(|name| !names.iter().any(|held| bare(held) == bare(name))));
        }
        match (facts, names.as_slice()) {
            ([_], [relation]) => {
                let value = Syntax::Variable(crate::syntax::tagged("", "shown"));
                self.said = vec![(relation.clone(), value)];
            }
            _ => self.several = names,
        }
    }

    /// The head the query reports, each slot as `fill` says it: as the
    /// fact an author could write back where the select reports a fact
    /// ([`row`](Self::row)), and as the head otherwise.
    fn reported(
        &self,
        fill: impl Fn(&Slot) -> Result<Option<Syntax>, Error>,
    ) -> Result<Syntax, Error> {
        let fill = &fill;
        if let Some(answer) = &self.answer {
            let fields = self.fields.iter();
            return crate::phase::answer::filled(answer, &|label| {
                let field = fields.clone().find(|(held, _, _)| held == label);
                field.map_or(Ok(None), |(_, _, slot)| fill(slot))
            });
        }
        if !self.several.is_empty() {
            return self.one_of_several(fill);
        }
        if self.said.is_empty() {
            return self.filled(fill);
        }
        let present = |slot: &Slot| {
            fill(slot)?.ok_or_else(|| Error::Refused(format!("a match leaves {slot:?} absent")))
        };
        let mut items = Vec::with_capacity(self.said.len() * 2);
        for (index, (relation, written)) in self.said.iter().enumerate() {
            // Each relation is said with what it matched, under the field
            // of the row its place in the fact names
            // ([`crate::phase::ask::row_field`]): the relation itself,
            // never a field of a name alike. A fact of one relation is
            // reported by its own read, whose one field is the relation.
            let label = crate::phase::ask::row_field(index);
            // A select whose other premises read more of the subject, one
            // that may be missing among them, merges them into one read of
            // the domain, whose fields are named by the claims' attributes,
            // not by position: the relation's is the one bound to the
            // variable it was written with, which is its value whatever the
            // field is called.
            let bound = match written {
                Syntax::Variable(name) => Some(
                    self.variables
                        .get(name)
                        .cloned()
                        .unwrap_or_else(|| format!("?{name}")),
                ),
                _ => None,
            };
            let field = self
                .fields
                .iter()
                .find(|(held, _, _)| *held == label)
                .or(match self.fields.as_slice() {
                    [field] if self.said.len() == 1 => Some(field),
                    _ => None,
                })
                .or_else(|| {
                    let bound = bound.as_deref()?;
                    // Read straight from the match, or through the
                    // record of the row a filter or `unless` reads it by.
                    self.fields.iter().find(|(_, _, slot)| match slot {
                        Slot::Bound(name) => name == bound,
                        Slot::Field(_, key) => key == bound,
                        _ => false,
                    })
                });
            let value = match (field, written) {
                (Some((_, key, slot)), _) => match (key, fill(slot)?) {
                    // An optional relation the match finds absent is
                    // said of nothing: no relation is printed for it.
                    (_, None) => continue,
                    (None, Some(value)) => value,
                    (Some(key), Some(value)) => Syntax::Map(vec![(present(key)?, value)]),
                },
                // A relation written with a constant, which binds no
                // field, matched that constant.
                (None, Syntax::Constant(_)) => written.clone(),
                (None, _) => {
                    return Err(Error::Refused(format!(
                        "the row of {relation} says no value of it"
                    )));
                }
            };
            items.push(
                crate::syntax::entity(&format!("{relation}:"))
                    .map(Syntax::Constant)
                    .unwrap_or_else(|_| Syntax::Reference(relation.clone())),
            );
            items.push(crate::phase::answer::asked(written, value));
        }
        Ok(Syntax::Application(
            Box::new(present(&self.entity)?),
            Parameters {
                items,
                ..Parameters::default()
            },
        ))
    }

    /// The fact that a row of a query of several says: of the relation it says
    /// it is of, and what it holds ([`crate::phase::query`]).
    fn one_of_several(
        &self,
        fill: impl Fn(&Slot) -> Result<Option<Syntax>, Error>,
    ) -> Result<Syntax, Error> {
        use crate::phase::query::{HELD, WHICH};
        let nothing = || Error::Refused("a row of a query says none of its facts".into());
        let (_, _, slot) = self.fields.first().ok_or_else(nothing)?;
        let (of, row) = (fill(&self.entity)?, fill(slot)?);
        let (Some(of), Some(Syntax::Map(members))) = (of, row) else {
            return Err(nothing());
        };
        let member = |name: &str| {
            let mut members = members.iter();
            let found = members.find(|(key, _)| crate::phase::member(key) == Some(name));
            found.map(|(_, held)| held.clone())
        };
        let which = member(WHICH).and_then(|which| which.to_string().parse::<usize>().ok());
        let relation = which.and_then(|which| self.several.get(which));
        let (Some(relation), Some(held)) = (relation, member(HELD)) else {
            return Err(nothing());
        };
        Ok(Syntax::Application(
            Box::new(of),
            Parameters {
                items: vec![crate::phase::keyword(relation), held],
                ..Parameters::default()
            },
        ))
    }

    /// What `slot` is bound to in `conclusion`, as the tree that says it.
    fn form(&self, conclusion: &ConceptConclusion, slot: &Slot) -> Result<Syntax, Error> {
        match slot {
            Slot::Is(form) => Ok(form.clone()),
            Slot::Bound(name) => conclusion
                .source()
                .lookup(&Variable::<Any>::var(name.as_str()))
                .and_then(|binding| binding.content())
                .map(|value| written(&value))
                .map_err(|error| Error::Refused(format!("a match binds no {name}: {error}"))),
            Slot::Built(pattern) => pattern
                .build(conclusion.source())
                .map(|value| written(&value))
                .ok_or_else(|| Error::Refused("a match leaves a part of a struct unbound".into())),
            Slot::Field(record, key) => {
                within(conclusion, record, key).map(|value| written(&value))
            }
        }
    }

    /// The head the query reports, each slot as `fill` says it.
    /// A field `fill` says nothing of, an optional one the match finds
    /// absent, is left out.
    fn filled(
        &self,
        fill: impl Fn(&Slot) -> Result<Option<Syntax>, Error>,
    ) -> Result<Syntax, Error> {
        let present = |slot: &Slot| {
            fill(slot)?.ok_or_else(|| Error::Refused(format!("a match leaves {slot:?} absent")))
        };
        let mut operand = Parameters {
            items: vec![present(&self.entity)?],
            ..Parameters::default()
        };
        // An entry of a collection is said under its key, as the
        // attribute it is: `(xyz.example.notebook {:of notebook:1 :N1 block:a})`.
        for (label, key, slot) in &self.fields {
            let Some(value) = fill(slot)? else {
                continue;
            };
            let label = match key.as_ref().map(present).transpose()? {
                Some(Syntax::Constant(Value::String(key))) => key,
                Some(other) => other.to_string(),
                None => label.clone(),
            };
            operand.terms.insert(label, value);
        }
        // A derived attribute is answered by the name it is written by,
        // `list/count-open`, never the hash its relation is named by: that
        // is what the query keeps.
        Ok(Syntax::Application(
            Box::new(Syntax::Reference(self.domain.clone())),
            operand,
        ))
    }
}

/// Whether `conclusion` binds `name` absent: an optional field it found
/// no claim of.
fn absent(conclusion: &ConceptConclusion, name: &str) -> bool {
    matches!(
        conclusion.source().lookup(&Variable::<Any>::var(name)),
        Ok(dialog_query::Binding::Absent)
    )
}

/// Whether a map's text key reads as a name.
pub(crate) fn label(key: &str) -> bool {
    key.starts_with(|first: char| first.is_ascii_lowercase())
        && key.chars().all(|part| {
            part.is_ascii_lowercase() || part.is_ascii_digit() || matches!(part, '-' | '.' | '/')
        })
}

/// The quoted form that says `value`, `'(app/greet ?who)`: `None` where no
/// text reads back as the value.
pub(crate) fn quoted(value: &Value) -> Option<Syntax> {
    let form = Syntax::try_from(value).ok()?;
    let read = crate::read(&form.to_string()).ok()?;
    let [read] = read.as_slice() else {
        return None;
    };
    let again = Syntax::try_from(read).ok()?.value().ok()?;
    (again == *value).then(|| crate::phase::apply(QUOTE, vec![form]))
}

/// A value, as the tree that says it. A tuple is said as `[a b]`, a set as
/// `#{a b}` and a list as `'(a b)`.
pub(crate) fn written(value: &Value) -> Syntax {
    match value {
        // A map has no order. It is said by its keys in the order of
        // their written form, which is not the order it is kept in.
        // A key that is a symbol is one after a quote alone, `'{?k 1}`.
        Value::Composite(composite)
            if composite.is_map()
                && (composite.entries()).any(|(key, _)| matches!(key, Value::Symbol(_)))
                && let Some(quoted) = quoted(value) =>
        {
            quoted
        }
        Value::Composite(composite) if composite.is_map() => {
            let mut entries: Vec<(Syntax, Syntax)> = composite
                .entries()
                .map(|(key, value)| {
                    let key = match key {
                        // A key that reads as a name is the field name it was
                        // written as; any other text is text.
                        // A key named as a type word is the keyword it was
                        // written as, `{:text "x"}`: the bare word is a
                        // dictionary's key type.
                        Value::String(key) if label(&key) && crate::phase::is_type_word(&key) => {
                            crate::syntax::entity(&format!("{key}:"))
                                .map(Syntax::Constant)
                                .unwrap_or(Syntax::Reference(key))
                        }
                        Value::String(key) if label(&key) => Syntax::Reference(key),
                        other => written(&other),
                    };
                    (key, written(&value))
                })
                .collect();
            // A name and a type word are both said as a keyword,
            // `{:list … :text …}`, though one is a name and the other a
            // constant: the order is by the word, whatever it is.
            entries.sort_by_key(|(key, _)| key.to_string().trim_start_matches(':').to_owned());
            Syntax::Map(entries)
        }
        // A set is said as one, `#{1 3}`, its members in the order it
        // keeps them.
        Value::Composite(composite) if composite.is_set() => {
            crate::view::shape::set_of(composite.items().map(|member| written(&member)))
        }
        // A list is the form after a quote, `'(app/greet ?who)`. One that is
        // no form, an empty list or one that holds bytes, stays the value it
        // is and is shown as what has no written form (`Syntax::printed`).
        Value::Composite(composite) if composite.is_list() => {
            quoted(value).unwrap_or_else(|| Syntax::Constant(value.clone()))
        }
        Value::Composite(composite) => {
            Syntax::Tuple(composite.items().map(|item| written(&item)).collect())
        }
        Value::Bytes(bytes) | Value::Record(bytes) => Syntax::Tuple(
            bytes
                .iter()
                .map(|byte| Syntax::Constant(Value::UnsignedInt(u64::from(*byte).into())))
                .collect(),
        ),
        // A symbol is written with its quote, `'app.todo/text`. One whose name
        // reads as another word, `1` or `_`, keeps the `/` of no domain.
        Value::Symbol(symbol) => quoted(value).unwrap_or_else(|| {
            crate::phase::apply(QUOTE, vec![Syntax::Reference(symbol.to_string())])
        }),
        other => Syntax::Constant(other.clone()),
    }
}

/// The domain a description is kept in, as a fact about what it
/// describes. Dialog-DB reserves `dialog.` for what it writes itself, so
/// `dialog.meta/description` cannot be written from here.
pub const DESCRIBED: &str = "syntax.meta";

/// The field a report's row of several columns is concluded under, as
/// one record.
const RECORD: &str = "row";

/// How many characters of a site's reference name its report relation.
pub(crate) const SITE: usize = 12;

#[cfg(any(test, feature = "inspect"))]
std::thread_local! {
    /// [`SITE`], which a test shortens to make two sites meet. It is not
    /// in a build without the `inspect` feature, where names take
    /// [`SITE`] characters always.
    pub(crate) static SITE_LENGTH: std::cell::Cell<usize> = const { std::cell::Cell::new(SITE) };
}

/// Site names of `length` characters on this thread while what this
/// gives is held: a test shortens them to make two sites meet.
#[cfg(test)]
pub(crate) fn sites_named_with(length: usize) -> SitesNamed {
    SitesNamed(SITE_LENGTH.with(|held| held.replace(length)))
}

/// While held, site names are as [`sites_named_with`] made them; let go,
/// they are as they were, though the test that held it panicked.
#[cfg(test)]
#[must_use = "site names are given back when this is dropped"]
pub(crate) struct SitesNamed(usize);

#[cfg(test)]
impl Drop for SitesNamed {
    fn drop(&mut self) {
        SITE_LENGTH.with(|held| held.set(self.0));
    }
}

/// How many characters of a site's reference name its report relation.
fn site_length() -> usize {
    #[cfg(any(test, feature = "inspect"))]
    return SITE_LENGTH.with(std::cell::Cell::get);
    #[cfg(not(any(test, feature = "inspect")))]
    SITE
}

/// The site a report, or a write run once, is named by: a reference of
/// the tree of the rule it came of, whole. It names a relation of the
/// notation's own, never stored or synced, so it needs only to tell two
/// rules apart and to be the same for one rule: it is taken of the tree's
/// structure as it is held, in one pass, where the tree's content
/// reference ([`Syntax::reference`]) re-encodes each node under its
/// parent, a cost that grows with how deep the tree is, which every read
/// naming a layer, `(:in {:of … :at :memory})`, deepens.
///
/// A hash of the `Debug` form, not of the canonical encoding identities
/// use: `Debug` is no stable format (a derive, a field name or the
/// standard library can change it), which is acceptable only because a
/// site never leaves the process. It names a laid relation
/// (`dialog.n.report.*`, set aside if a peer concludes one) and a
/// variable tag inside the same rule, both on the query or the session
/// overlay; it is in no stored body, no identity, nothing synced, and
/// no report a peer or another release compares. Should a site ever be
/// stored or compared across processes, hash the canonical encoding
/// instead. `Debug` of a tree is deterministic: `Syntax` holds boxes,
/// vectors and a `BTreeMap`, and prints no address.
fn site(form: &Syntax) -> String {
    let held = format!("{form:?}");
    dialog_corpus::Value::Bytes(held.into_bytes())
        .reference()
        .to_string()
}

/// The namespace of the relations a report derives, each named by a hash
/// of its site.
pub const REPORTED: &str = dialog_query::notation::REPORTED;

/// The relation a write that runs once reads what it writes from.
pub const ONCE_WRITE: &str = dialog_query::notation::ONCE_WRITE;

/// Compile an analyzed tree: the third phase, from a rule of the
/// primitive to what Dialog-DB runs.
///
/// Plumbing: an embedder applies a document with [`stage`](crate::stage)
/// and [`answer`](crate::answer), and should prefer them over this.
pub fn compile(form: &Syntax) -> Result<Vec<Step>, Error> {
    // What is said of the tree is said by the names it was written with.
    let names = crate::syntax::derived_names(form);
    let told = |text: &str| crate::syntax::told_with(text, &names);
    if let Some(refused) = write_refusal(form) {
        return Err(refused.said(&told));
    }
    let mut steps = compiled(form).map_err(|error| error.said(&told))?;
    for step in &mut steps {
        step.name_reads(&names);
    }
    Ok(steps)
}

/// The query that the select `form` compiles to, for its premises alone
/// ([`Query::premised`]): the rule that would derive its rows is not made, which
/// takes most of the time of [`compile`]. What a caller makes of the premises
/// types and plans them again, and refuses what the rule would be refused for.
pub(crate) fn premised(form: &Syntax) -> Result<Query, Error> {
    let names = crate::syntax::derived_names(form);
    let told = |error: Error| error.said(&|text: &str| crate::syntax::told_with(text, &names));
    if let Some(refused) = write_refusal(form) {
        return Err(told(refused));
    }
    let query = || {
        let rule = Rule::parse(form)?;
        let Head::Report(read) = &rule.head else {
            return Err(Error::Refused(format!("{form} asks nothing")));
        };
        match report(&rule, read, &site(form), For::Premises)? {
            Step::Query(query) => Ok(*query),
            _ => Err(Error::Refused(format!("{form} is not one query"))),
        }
    };
    query().map_err(told)
}

/// Why nothing may write what the primitive rule `form` writes, where it
/// writes what only the notation writes: the one test of writes, which
/// the analyzer asks of every rule it makes and [`compile`] of every tree
/// it is given, however it was built. A hash of the notation's, a
/// malformed derived attribute, a write into the notation's namespace or
/// into its record of descriptions, `syntax.meta`, a field `this:`, and a
/// field named by an attribute that is none of a domain's.
pub(crate) fn write_refusal(form: &Syntax) -> Option<Error> {
    writes_reserved(form).map(|refused| refused.unwrap_or_else(|error| error))
}

fn writes_reserved(form: &Syntax) -> Option<Result<Error, Error>> {
    use crate::syntax::{DERIVED, Named, named};
    // A hash of the notation's is no name a tree holds: a derived
    // attribute is named by what was written, `dialog.n.c/list/label`,
    // and Dialog-DB's name for it is made here. Nor is a malformed name of
    // one.
    let mut open = vec![form];
    while let Some(part) = open.pop() {
        let mut names: Vec<&str> = Vec::new();
        match part {
            Syntax::Reference(name) => names.push(name),
            Syntax::Application(operator, operand) => {
                names.extend(operand.terms.keys().map(String::as_str));
                open.extend(operand.terms.values());
                open.extend(operand.items.iter());
                open.push(operator);
            }
            Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
                open.push(key);
                open.push(value);
            }),
            Syntax::Tuple(items) => open.extend(items.iter()),
            _ => {}
        }
        for name in names {
            let relation = match name.rsplit_once('/') {
                Some((relation, _)) if named(name) != Named::Derived => relation,
                _ => name,
            };
            if relation.starts_with(DERIVED) && named(relation) != Named::Derived {
                return Some(Ok(Error::Reserved(name.to_string())));
            }
        }
    }
    // A head into the record of descriptions written as its attribute,
    // `(syntax.meta/description {:of ?t :is ?n})`, as a document's is.
    if let [head, ..] = form
        .operand()
        .map_or(&[][..], |operand| operand.items.as_slice())
        && form.applies() == Some("rule")
    {
        let written = match head.applies() {
            Some("assert" | "retract") => head.operand().and_then(|operand| operand.items.first()),
            _ => Some(head),
        };
        if written
            .and_then(Syntax::applies)
            .and_then(|name| name.split_once('/'))
            .is_some_and(|(domain, _)| domain == DESCRIBED)
        {
            return Some(Ok(Error::Reserved(DESCRIBED.to_string())));
        }
    }
    // A primitive `deduce` or `induce` writing into the record of
    // descriptions, `syntax.meta`, is refused as reserved.
    if let Ok(definition) = crate::phase::primitive::Definition::read(form) {
        use crate::phase::primitive::The;
        for fact in definition.assert.iter().chain(&definition.retract) {
            let described = match &fact.the {
                The::Attribute(attribute) => attribute
                    .split_once('/')
                    .is_some_and(|(domain, _)| domain == DESCRIBED),
                The::Entry { domain, .. } => domain == DESCRIBED,
                The::Variable(_) => false,
            };
            if described {
                return Some(Ok(Error::Reserved(DESCRIBED.to_string())));
            }
        }
        return None;
    }
    let rule = Rule::parse(form).ok()?;
    let read = match &rule.head {
        Head::Assert(read) | Head::Retract(read) | Head::Hold(read) | Head::Derive(read) => read,
        Head::Report(_) => return None,
    };
    // The record of what is described is the notation's to write.
    if read.domain == DESCRIBED {
        return Some(Ok(Error::Reserved(DESCRIBED.to_string())));
    }
    // `this` is what every rule calls the entity: no field is named so.
    if read.fields.iter().any(|field| field.label == "this") {
        return Some(Ok(Error::Reserved("this:".to_string())));
    }
    // A rule derives a derived attribute it names, and writes nothing
    // into one; it writes nothing into the rest of the namespace.
    let derives = matches!(rule.head, Head::Derive(_)) && read.written.is_some();
    if !derives && (read.written.is_some() || named(&read.domain) == Named::Reserved) {
        return Some(Ok(Error::Reserved(read.written.as_ref().map_or_else(
            || read.domain.clone(),
            |written| format!("{DERIVED}/{written}"),
        ))));
    }
    // What Dialog-DB keeps for itself under `dialog.` it refuses to
    // commit, and the notation refuses to write, in the author's terms.
    if matches!(rule.head, Head::Assert(_) | Head::Retract(_))
        && let Some(field) = read.fields.iter().find(|field| {
            // The notation's own, under `dialog.n`, it refuses as its
            // own, below.
            writes_into_dialog(&field.attribute)
                && !matches!(named(&field.attribute), Named::Reserved | Named::Derived)
        })
    {
        // A rule's body is refused as every document's write of it is.
        if field.attribute == RULE_BODY {
            return Some(Ok(Error::DialogOwned(field.attribute.clone())));
        }
        return Some(Ok(Error::Refused(format!(
            "`{}` is Dialog-DB's own: an attribute under `dialog.` is the database's to write, \
             but for a layer's declaration, a command's status and a page's parameters; read \
             it, and write your own domain, `xyz.…`",
            field.attribute
        ))));
    }
    // A field is written as an attribute of the head's domain, or, where
    // its field name holds a `/`, as the attribute the field name names: that must
    // be an attribute of a domain, and none of the notation's.
    read.fields.iter().find_map(|field| {
        if !field.label.contains('/') {
            return None;
        }
        match named(&field.attribute) {
            Named::Reserved | Named::Derived => Some(Ok(Error::Reserved(field.label.clone()))),
            Named::Attribute
                if field
                    .attribute
                    .split_once('/')
                    .is_some_and(|(domain, _)| domain == DESCRIBED) =>
            {
                Some(Ok(Error::Reserved(field.label.clone())))
            }
            Named::Attribute => None,
            _ => Some(Err(Error::Refused(format!(
                "{form} writes `{}:`, which is no attribute of a domain: a field is written as \
                 an attribute of its read's domain, or of another named with its domain, \
                 `io.contact/email`",
                field.label
            )))),
        }
    })
}

/// Whether Dialog-DB refuses to commit a write of `attribute` from an
/// application: one under `dialog.`, but for a durable layer's
/// declaration, a command's status and a page's path parameters, until
/// each moves to a command the engine answers (R39). A rule's storage, a
/// concept's marker, a layer's pointer, a command's or a provider's row
/// and a durable layer's pointer are among the refused: the engine alone
/// writes them. The very test the commit applies,
/// [`dialog_corpus::tree::is_reserved`];
/// `it_refuses_the_writes_into_dialog_that_dialog_db_refuses`
/// (`tests/notation.rs`) commits each on a real branch and fails when
/// the two part. A rule's body, `dialog.rule/source`, which the engine
/// takes from a rule installed through its API, is refused as well: a
/// document writes a rule with `deduce` or `induce`, never as a fact,
/// whatever the text it would write (the maintainer's ruling of
/// 2026-12-16).
pub(crate) fn writes_into_dialog(attribute: &str) -> bool {
    dialog_corpus::tree::is_reserved(attribute) || attribute == RULE_BODY
}

/// The relation a rule's body is stored under.
pub(crate) const RULE_BODY: &str = "dialog.rule/source";

/// [`compile`], with no check of what `form` names and its refusals as
/// they are made.
/// The primitive head a stored rule's retraction expands to, from
/// `(uninstall deduce:1:…)`: no document writes it.
pub(crate) const UNRULED: &str = dialog_query::notation::UNRULED;

pub(crate) fn compiled(form: &Syntax) -> Result<Vec<Step>, Error> {
    compiled_with(form, &crate::phase::compile::Shapes::new(), Lowers::Now)
}

/// [`compiled`], a primitive rule that places the value of a rule of
/// `shapes` in its own a call of it.
pub(crate) fn compiled_with(
    form: &Syntax,
    shapes: &crate::phase::compile::Shapes,
    lowers: Lowers,
) -> Result<Vec<Step>, Error> {
    // What is said of what a step reads is said by the names the form
    // was written with, as [`compile`] gives them.
    let names = crate::syntax::derived_names(form);
    let mut steps = compiled_under(form, shapes, lowers)?;
    for step in &mut steps {
        step.name_reads(&names);
    }
    Ok(steps)
}

/// [`compiled_with`], before each query is given the names its form
/// wrote.
fn compiled_under(
    form: &Syntax,
    shapes: &crate::phase::compile::Shapes,
    lowers: Lowers,
) -> Result<Vec<Step>, Error> {
    // A primitive core form, a rule or a write made once, the form the
    // way down gives and one a document may write, is compiled by the
    // phase that compiles the primitive forms.
    if form.applies().and_then(crate::phase::Kind::of).is_some() {
        return crate::phase::compile::compiled_with(form, shapes, lowers);
    }
    if form.applies() == Some(UNRULED) {
        return match form.operand().map(|operand| operand.items.as_slice()) {
            Some([Syntax::Constant(dialog_corpus::Value::Entity(rule))]) => {
                Ok(vec![Step::Unrule(rule.clone())])
            }
            _ => Err(Error::Refused(format!(
                "{form}: a stored rule is uninstalled by its entity, `(uninstall deduce:1:…)`"
            ))),
        };
    }
    let mut steps = Vec::new();
    for rule in retracted(Rule::parse(form)?, form)? {
        steps.extend(ruled(rule, form)?);
    }
    Ok(steps)
}

/// The steps one rule of `form` compiles to.
pub(crate) fn ruled(rule: Rule, form: &Syntax) -> Result<Vec<Step>, Error> {
    if let Head::Assert(read) | Head::Hold(read) | Head::Derive(read) = &rule.head {
        unlisted(read)?;
    }
    if rule.once {
        return Ok(vec![once(&rule, form)?]);
    }
    if let Some(patterned) = by_pattern(&rule)? {
        return patterned.iter().map(|rule| once(rule, form)).collect();
    }
    if rule.when.is_empty() {
        if !rule.unless.is_empty() {
            return Err(Error::Refused(format!(
                "{form} says what must not hold and nothing that must"
            )));
        }
        return Ok(vec![ground(&rule.head)?]);
    }
    // A head's layer variable is bound by what the rule reads, as a
    // field's is. Dialog-DB takes a layer it is not given for the
    // primary, so one nothing binds is refused here, or the write would
    // land there unsaid.
    if let Head::Derive(read) | Head::Assert(read) | Head::Retract(read) | Head::Hold(read) =
        &rule.head
    {
        let bound = rule.bound();
        if let Some((field, layer)) = read.fields.iter().find_map(|field| match &field.layer {
            Some(Term::Variable(layer)) if !bound.contains(layer) => Some((field, layer)),
            _ => None,
        }) {
            return Err(Error::Refused(format!(
                "{} is written `:in ?{layer}`, and no premise binds ?{layer}: name its layer, \
                 `:in :session`, or read ?{layer} in the rule's premises",
                field.attribute
            )));
        }
    }
    let mut steps = match &rule.head {
        Head::Derive(read) => vec![deduce(&rule, read)?],
        Head::Assert(read) => vec![Step::Induce(Box::new(
            induce(&rule, read, "assert!")?.into(),
        ))],
        Head::Retract(read) => vec![Step::Induce(Box::new(
            induce(&rule, read, "retract!")?.into(),
        ))],
        Head::Hold(read) => {
            let issuing = induce(&rule, read, "assert!")?;
            vec![
                Step::Transient(issuing.conclusion().this()),
                Step::Induce(Box::new(issuing.into())),
            ]
        }
        Head::Report(read) => {
            if read.named(&rule.bound()).is_empty() {
                return Err(Error::Refused(format!("{form} reports no field")));
            }
            // The relation a report is derived into is named by its
            // rule.
            let site = site(form);
            vec![report(&rule, read, &site, For::Answers)?]
        }
    };
    // What a rule says it is for is a fact about the rule, kept beside
    // it: Dialog-DB leaves a description out of what a rule is and out
    // of what it stores of one.
    let kept = steps.iter().find_map(|step| match step {
        Step::Deduce(rule) => Some(rule.this()),
        Step::Induce(rule) => Some(rule.this()),
        Step::Shaped(shaped) => shaped.rule().map(|rule| rule.this()),
        _ => None,
    });
    if let (Some(description), Some(entity)) = (&rule.description, kept) {
        steps.push(Step::Assert(statement(
            &Read {
                domain: DESCRIBED.into(),
                written: None,
                entity: Term::Entity(entity.as_str().to_string()),
                fields: vec![Field {
                    label: "description".into(),
                    attribute: format!("{DESCRIBED}/description"),
                    term: Term::Text(description.clone()),
                    kind: Some("text".into()),
                    pick: None,
                    cardinality: Some("one".into()),
                    listed: Vec::new(),
                    only: None,
                    deduced: None,
                    layer: None,
                    key: None,
                    optional: false,
                }],
            },
            false,
        )?));
    }
    Ok(steps)
}

/// What a rule of the primitive forms is: one that deduces while its
/// premises hold, or one that writes when they come to hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// `deduce`.
    Deduce,
    /// `induce`.
    Induce,
}

/// One write of a rule of the primitive forms: the fact it writes, and
/// whether it retracts it.
#[derive(Clone, Debug)]
pub(crate) struct Written {
    /// Whether the write retracts the fact.
    pub retract: bool,
    /// The fact, a read of one entity's fields.
    pub read: Read,
}

/// The one rule a primitive `deduce` or `induce` is: every fact it
/// asserts and retracts a write of one Dialog-DB rule over its premises,
/// each write about its own entity (`rule::write`, body format 6). With
/// no premise it is a write made once, a statement a fact.
///
/// A retraction of `_` takes back every claim of the field: the engine's
/// write of a blank, which retracts nothing where the cell holds none and
/// leaves the rule's other writes to be made. A retraction of a variable
/// no premise binds is refused, for `_`.
///
/// A record, in a fact's value, in what `entity-from` is given or in a
/// value written, is the pattern in the cell it was written in, and
/// each fact, formula, constraint and write is one member of the rule.
///
/// An `induce` written as an effect is labeled with what it is called and
/// the attribute it fires on, `label`, which is part of what it is; a
/// rule written with neither is given the default, and is the rule it was.
pub(crate) fn rule_of(
    kind: Kind,
    description: Option<&str>,
    label: dialog_query::rule::canonical::Label,
    when: Vec<Premise>,
    unless: Vec<Premise>,
    heads: Vec<Written>,
    form: &Syntax,
) -> Result<Vec<Step>, Error> {
    let Some(first) = heads.first().map(|head| head.read.clone()) else {
        return Err(Error::Refused(format!("{form} writes nothing")));
    };
    let rule = Rule {
        description: description.map(str::to_string),
        once: false,
        head: Head::Derive(first.clone()),
        when,
        unless,
    };
    for head in &heads {
        unlisted(&head.read)?;
    }
    if rule.when.is_empty() {
        if !rule.unless.is_empty() {
            return Err(Error::Refused(format!(
                "{form} says what must not hold and nothing that must"
            )));
        }
        // A retract by pattern among a rule's heads, one a field: with `_`
        // as its entity it stands with no other field (see [`by_pattern`]).
        if kind == Kind::Induce
            && heads.len() > 1
            && heads
                .iter()
                .any(|head| head.retract && patterned(&head.read))
            && heads.iter().any(|head| head.read.entity == Term::Blank)
        {
            return Err(Error::Refused(format!(
                "{form} retracts with `_` as its entity and names more than one field, and \
                 whether it takes each field of every entity or the fields of the entities \
                 holding all of them is not decided: retract each field on its own"
            )));
        }
        return heads
            .iter()
            .map(|head| match (kind, head.retract) {
                (Kind::Deduce, _) => {
                    ground(&Head::Derive(head.read.clone())).map(|step| vec![step])
                }
                (Kind::Induce, true) => {
                    let retract = Rule {
                        description: description.map(str::to_string),
                        once: false,
                        head: Head::Retract(head.read.clone()),
                        when: Vec::new(),
                        unless: Vec::new(),
                    };
                    match by_pattern(&retract)? {
                        Some(patterned) => patterned.iter().map(|rule| once(rule, form)).collect(),
                        None => ground(&retract.head).map(|step| vec![step]),
                    }
                }
                (Kind::Induce, false) if on_channel(&head.read) => {
                    ground(&Head::Hold(head.read.clone())).map(|step| vec![step])
                }
                (Kind::Induce, false) => {
                    ground(&Head::Assert(head.read.clone())).map(|step| vec![step])
                }
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|steps| steps.into_iter().flatten().collect());
    }
    // A retraction of `_` retracts whatever the cell holds: its value is
    // a blank, and the engine reads nothing the author did not write. A
    // variable no premise binds names nothing, so one the author wrote is
    // refused for `_`, which says what it means; one the notation wrote,
    // for a field the author left out, is the blank it stands for.
    let mut heads = heads;
    let bound = rule.bound();
    for head in heads.iter_mut().filter(|head| head.retract) {
        for field in &mut head.read.fields {
            match &field.term {
                Term::Variable(name) if !bound.contains(name) && !syntax::unwritten(name) => {
                    return Err(Error::Refused(format!(
                        "{} retracts ?{name}, and no premise binds ?{name}: write `_` to \
                         retract whatever the cell holds",
                        field.attribute
                    )));
                }
                Term::Variable(name) if !bound.contains(name) => field.term = Term::Blank,
                _ => {}
            }
        }
    }
    for head in &heads {
        let read = &head.read;
        // A deduction folds a write's value by `count` or by `list`; what
        // an induction writes is each row's own, and folds nothing.
        if let Some((field, apply)) = read.fields.iter().find_map(|field| match &field.term {
            Term::Fold { apply, .. } => Some((field, apply)),
            _ => None,
        }) {
            if kind == Kind::Induce || head.retract {
                return Err(Error::Refused(format!(
                    "{} folds its value, in a rule that writes: a write is made once a row, \
                     and a value folded over every row is deduced",
                    field.attribute
                )));
            }
            if apply != "count"
                && apply != crate::primitive::DISTINCT
                && !matches!(apply.as_str(), "max" | "min")
            {
                return Err(Error::Unsupported(format!(
                    "{} folds by {apply}: a deduction folds by `count`, `distinct`, `max` \
                     or `min`",
                    field.attribute
                )));
            }
        }
        // A write's layer variable is bound by what the rule reads.
        if let Some((field, layer)) = read.fields.iter().find_map(|field| match &field.layer {
            Some(Term::Variable(layer)) if !bound.contains(layer) => Some((field, layer)),
            _ => None,
        }) {
            return Err(Error::Refused(format!(
                "{} is written `:in ?{layer}`, and no premise binds ?{layer}: name its layer, \
                 `:in :session`, or read ?{layer} in the rule's premises",
                field.attribute
            )));
        }
        whole(read, &bound)?;
    }
    let mut scope = Scope {
        facts: true,
        ..Scope::default()
    };
    scope.body(&rule)?;
    let mut asserted = Vec::new();
    let mut retracted = Vec::new();
    for head in &heads {
        let read = &head.read;
        let of = match &read.entity {
            Term::Blank => {
                return Err(Error::Refused(format!(
                    "{} is concluded of no entity",
                    read.domain
                )));
            }
            other => scope.term(other, None)?,
        };
        for field in &read.fields {
            let mut attribute = attribute(field, Role::Attribute)?;
            let optional = attribute
                .as_object_mut()
                .and_then(|attribute| attribute.remove("optional"))
                .is_some();
            // The layer a write lands in is the one its fact names: a
            // command's is the channel, and a variable layer is
            // the one the premises bind it to.
            match &field.layer {
                Some(Term::Entity(layer)) => attribute["in"] = json!(layer),
                Some(Term::Variable(name)) => attribute["in"] = variable(&scope.name(name)),
                _ => {}
            }
            let is = match &field.term {
                Term::Blank if head.retract => json!({ "?": {} }),
                Term::Blank => {
                    return Err(Error::Refused(format!(
                        "{} is concluded with no value",
                        field.attribute
                    )));
                }
                // A record the write holds is built of what the premises
                // bind, the pattern in the write's value.
                Term::Struct(form) if has_variable(form) => {
                    let pattern = concluded(form, &mut |name| match name {
                        Some(name) => Variable::var(scope.name(name)),
                        None => Variable::blank(),
                    })?;
                    spelled(&pattern)?
                }
                Term::Formula(formula) if !TYPES.contains(&formula.name.as_str()) => {
                    let place = scope.fresh();
                    let lifted = scope.formula(formula, Some(variable(&place)))?;
                    scope.when.push(lifted);
                    variable(&place)
                }
                // A folded value is the variable folded, and the fold
                // beside it: what it applies, and what it orders or ranks
                // by. A record a `max` or a `min` picks is built in the body,
                // and the fold is of the variable it is bound to.
                Term::Fold { of: folded, .. } => match &**folded {
                    Term::Struct(record) if has_variable(record) => {
                        let pattern = concluded(record, &mut |name| match name {
                            Some(name) => Variable::var(scope.name(name)),
                            None => Variable::blank(),
                        })?;
                        let place = scope.fresh();
                        scope.shapes.push((place.clone(), record.clone(), pattern));
                        variable(&place)
                    }
                    folded => scope.term(folded, field.kind.as_deref())?,
                },
                other => scope.term(other, field.kind.as_deref())?,
            };
            let mut write = json!({ "attribute": attribute, "of": of.clone(), "is": is });
            if let Term::Fold {
                apply, by, fits, ..
            } = &field.term
            {
                let mut fold = json!({ "apply": apply });
                if let Some(fits) = fits {
                    fold["fits"] = spelled(&fitting(fits)?)?;
                }
                if let Some(by) = by {
                    fold["by"] = scope.term(by, None)?;
                }
                write["fold"] = fold;
            }
            if let Some((key, _)) = &field.key {
                write["key"] = scope.term(key, None)?;
            }
            if optional || field.optional {
                write["optional"] = json!(true);
            }
            match head.retract {
                true => retracted.push(write),
                false => asserted.push(write),
            }
        }
    }
    let patterns = scope.equalities();
    let mut body = Map::new();
    match kind {
        Kind::Deduce => {
            body.insert("deduce".into(), Json::Array(asserted));
        }
        Kind::Induce => {
            let mut writes = Map::new();
            if !asserted.is_empty() {
                writes.insert("assert".into(), Json::Array(asserted));
            }
            if !retracted.is_empty() {
                writes.insert("retract".into(), Json::Array(retracted));
            }
            body.insert("induce".into(), Json::Object(writes));
        }
    }
    body.insert("when".into(), Json::Array(scope.when));
    if !scope.unless.is_empty() {
        body.insert("unless".into(), Json::Array(scope.unless));
    }
    let body = Json::Object(body);
    let mut steps = vec![match kind {
        Kind::Deduce => {
            let mut descriptor: dialog_query::rule::DeduceDescriptor =
                serde_json::from_value(body).map_err(|error| refused("the rule", error))?;
            descriptor.deduce.when.extend(patterns);
            // What the lowering of a rule about syntax parts by is said by no
            // definition, and its rules are stored by none.
            let parts = |premise: &Proposition| {
                matches!(premise, Proposition::Constraint(Constraint::Partition(_)))
            };
            let compiled = match descriptor.deduce.when.iter().any(parts) {
                true => descriptor.compile_unstored(),
                false => descriptor.compile(),
            };
            let rule = compiled
                .and_then(DeductiveRule::strict)
                .map_err(|error| rule_refused(error, &first))?;
            Step::Deduce(Box::new(concluding_somewhere(rule)?.into()))
        }
        Kind::Induce => {
            let mut descriptor: dialog_query::rule::InduceDescriptor =
                serde_json::from_value(body).map_err(|error| refused("the rule", error))?;
            descriptor.induce.when.extend(patterns);
            descriptor.induce.label = label;
            Step::Induce(Box::new(
                descriptor
                    .compile()
                    .and_then(InductiveRule::strict)
                    .map_err(|error| rule_refused(error, &first))?
                    .into(),
            ))
        }
    }];
    // What a rule says it is for is a fact about the rule, kept beside
    // it: Dialog-DB leaves a description out of what a rule is.
    let entity = match &steps[0] {
        Step::Deduce(rule) => rule.this(),
        Step::Induce(rule) => rule.this(),
        _ => unreachable!("a rule is made above"),
    };
    if let Some(description) = description {
        steps.push(Step::Assert(statement(
            &Read {
                domain: DESCRIBED.into(),
                written: None,
                entity: Term::Entity(entity.as_str().to_string()),
                fields: vec![Field {
                    label: "description".into(),
                    attribute: format!("{DESCRIBED}/description"),
                    term: Term::Text(description.to_string()),
                    kind: Some("text".into()),
                    pick: None,
                    cardinality: Some("one".into()),
                    listed: Vec::new(),
                    only: None,
                    deduced: None,
                    layer: None,
                    key: None,
                    optional: false,
                }],
            },
            false,
        )?));
    }
    Ok(steps)
}

/// Whether every field `read` writes is on the channel: a
/// command's.
fn on_channel(read: &Read) -> bool {
    read.fields.iter().all(Field::on_channel)
}

/// The attribute the entry of the collection `domain` at `key` is written
/// under, or the refusal of a key the collection cannot hold.
pub(crate) fn entry(
    domain: &str,
    keyed: dialog_query::Keyed,
    key: &str,
) -> Result<dialog_corpus::Relation, Error> {
    let symbol = domain
        .parse()
        .map_err(|error| refused("the collection", error))?;
    dialog_query::The::collection(symbol, keyed)
        .entry(key)
        .map_err(|error| refused("the key", error))
}

fn refused(what: &str, error: impl std::fmt::Display) -> Error {
    let error = two_kinds(respelled(&error.to_string()));
    Error::Refused(format!("Dialog-DB refuses {what}: {error}"))
}

/// What the engine says of a variable that no value fits, `said`, in the
/// words of the notation. Any other error, one of a variable nobody wrote,
/// and one of two number types, which these words don't tell apart, is as
/// the engine has it.
pub(crate) fn two_kinds(said: String) -> String {
    let word = |atom: &str| {
        Some(match atom {
            "String" => "a text",
            "Boolean" => "a boolean",
            "UnsignedInt" | "SignedInt" | "Float" | "Decimal" => "a number",
            "Bytes" => "bytes",
            "Entity" => "an entity",
            "Symbol" => "a symbol",
            "Record" => "a record",
            "Map" => "a keyed collection",
            "Tuple" => "a tuple",
            "List" => "a list",
            _ => return None,
        })
    };
    let words = |kinds: &str| {
        let mut words: Vec<&str> = Vec::new();
        for atom in kinds.split('|').filter(|atom| *atom != "Nothing") {
            let word = word(atom)?;
            if !words.contains(&word) {
                words.push(word);
            }
        }
        (!words.is_empty()).then(|| words.join(" or "))
    };
    let told = || {
        let (before, rest) = said.split_once("Type inference failed: variable ?")?;
        let (name, rest) = rest
            .split_once(" has conflicting kinds across premises: constraint conflict between ")?;
        let (one, other) = rest.split_once(" and ")?;
        let (one, other) = (words(one)?, words(other)?);
        (one != other && !syntax::unwritten(name)).then(|| {
            format!(
                "{before}?{name} is {one} in one place and {other} in another, and no value is \
                 both"
            )
        })
    };
    told().unwrap_or(said)
}

/// A number as Dialog-DB reads it, under the type it was written under.
/// A whole number written with a point is the number it is where a
/// natural or an integer stands: `1.0` is one and `-0.0` is zero, one
/// number with `1` and `0` ([`crate::phase::claim::as_number`]), so
/// `(?n = -0.0)` of a natural `?n` asks for the stored `0` as the
/// pattern `(:a/n -0.0)` does.
///
/// A whole number past 64 bits is given by its digits ([`decimal`]), and the
/// field says the type.
fn number(text: &str, kind: Option<&str>) -> Result<Json, Error> {
    let not = |kind: &str| Error::Refused(format!("{text} is not {kind}"));
    // The number written out as a value of the whole-number type `word`,
    // where the type holds it exactly.
    let whole = |word: &str| {
        syntax::number(text)
            .ok()
            .and_then(|written| crate::phase::claim::as_number(word, &written))
    };
    // A sized number is parsed as its type, and the engine fits it to
    // the size, or refuses it.
    match kind.map(|kind| (kind, sized(kind).0)) {
        Some((word, "natural")) => match whole(word) {
            Some(Value::UnsignedInt(natural)) => match u64::try_from(natural) {
                Ok(natural) => Ok(Json::from(natural)),
                Err(_) => Ok(decimal(natural)),
            },
            _ => Err(not("natural")),
        },
        Some((word, "integer")) => match whole(word) {
            Some(Value::SignedInt(integer)) => match i64::try_from(integer) {
                Ok(integer) => Ok(json!({ "integer:": integer })),
                Err(_) => Ok(decimal(integer)),
            },
            _ => Err(not("integer")),
        },
        Some((_, "float")) => text
            .parse::<f64>()
            .map(Json::from)
            .map_err(|_| not("float")),
        Some((other, _)) if other != crate::primitive::NUMBER => Err(not(other)),
        _ => Ok(match syntax::number(text)? {
            Value::UnsignedInt(natural) => match u64::try_from(natural) {
                Ok(natural) => Json::from(natural),
                Err(_) => decimal(natural),
            },
            Value::SignedInt(integer) => match i64::try_from(integer) {
                Ok(integer) => Json::from(integer),
                Err(_) => decimal(integer),
            },
            Value::Float(float) => Json::from(float),
            written => match syntax::digits(&written) {
                Some(digits) => decimal(digits),
                None => return Err(not("a number")),
            },
        }),
    }
}

/// A number no JSON number is, a whole one past 64 bits or one of more digits
/// than a float holds, by its digits: `{"decimal:": "18446744073709551616"}`.
/// A stored rule holds a number so too, and it is one number with the same
/// one of another type.
fn decimal(digits: impl std::fmt::Display) -> Json {
    json!({ "decimal:": digits.to_string() })
}

/// Whether `written`, a term as Dialog-DB reads it, is a number written by its
/// digits ([`decimal`]).
fn is_decimal(written: &Json) -> bool {
    written.get("decimal:").is_some()
}

/// The pattern a struct or a tuple, written `[a b]`, is, and a
/// quoted form, `'(todo ?t)`, the form as data. A key is text: a field name
/// as it is written, or text itself.
/// `name` says what a variable goes by where the pattern stands, and
/// what a blank, given no name, is there.
///
/// `open` is how a struct that is read is meant: a struct with no
/// `...` is any record that holds what it says, so it takes the entries
/// it does not name under a blank. Where a struct is written it is the
/// record of what it says and no more. A list is its items either way.
fn shape(
    form: &Syntax,
    open: bool,
    name: &mut dyn FnMut(Option<&str>) -> Variable<Any>,
) -> Result<Pattern, Error> {
    let meant = match open {
        true => Meant::Open,
        false => Meant::Closed,
    };
    shape_as(form, meant, name)
}

/// [`shape`] of what a rule concludes or writes: closed, and a set in
/// it, `#{"pinned" ?tag}`, is the set of what its members are
/// ([`Pattern::set_of`]) where a set that is read parts a set. Nothing
/// is parted where a value is built, so no member is checked against
/// another, and two that come to one value are one member.
fn concluded(
    form: &Syntax,
    name: &mut dyn FnMut(Option<&str>) -> Variable<Any>,
) -> Result<Pattern, Error> {
    shape_as(form, Meant::Built, name)
}

/// What the value a pick chooses has to be, `fits` as the analyzer says it
/// from a claim: a pattern of blanks, each of the type its place takes.
fn fitting(fits: &Syntax) -> Result<Pattern, Error> {
    let mut count = 0;
    let pattern = shape(fits, false, &mut |_| {
        // A member that may be missing is read by a variable, so each place
        // has one here, and none is kept.
        count += 1;
        Variable::var(format!("place{count}"))
    })?;
    Ok(pattern.map_terms(&|term| match (term.name(), term.kind()) {
        (Some(_), Some(kind)) => Variable::<Any>::blank().with_kind(kind),
        (Some(_), None) => Variable::blank(),
        (None, _) => term.clone(),
    }))
}

/// Whether a part of `node`, a form after a backtick, stands for a value
/// it does not say: a variable, `_`, or what follows a `...`.
pub(crate) fn says_more(node: &Syntax) -> bool {
    rest_of(node).is_some()
        || matches!(node, Syntax::Variable(_) | Syntax::Blank)
        || (node.applies() != Some(QUOTE)
            && crate::phase::expand::children(node)
                .into_iter()
                .any(|(_, part)| says_more(part)))
}

/// What each variable of `form`, a form after a backtick, takes of `value`;
/// `None` where the value is not of the form.
pub(crate) fn parts_of(form: &Syntax, value: &Value) -> Option<Vec<(String, Value)>> {
    let pattern = shape(form, true, &mut |name| match name {
        Some(name) => Variable::<Any>::var(name),
        None => Variable::blank(),
    })
    .ok()?;
    let mut taken = dialog_query::Match::new();
    pattern.unify(value, &mut taken).ok()?.then_some(())?;
    Some(
        pattern
            .variables()
            .into_iter()
            .filter_map(|name| Some((name.to_string(), taken.value_of(name)?.clone())))
            .collect(),
    )
}

/// How the pattern [`shape_as`] makes is meant.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Meant {
    /// Read: a struct takes the entries it does not name.
    Open,
    /// The record of what it says and no more.
    Closed,
    /// [`Meant::Closed`], built and never taken apart ([`concluded`]).
    Built,
}

fn shape_as(
    form: &Syntax,
    open: Meant,
    name: &mut dyn FnMut(Option<&str>) -> Variable<Any>,
) -> Result<Pattern, Error> {
    fn key(node: &Syntax) -> Result<String, Error> {
        match node {
            Syntax::Constant(Value::String(text)) => Ok(text.clone()),
            Syntax::Reference(label) => Ok(label.clone()),
            // A member named as a type word is written as a keyword,
            // `{:text ?x}`.
            other if other.as_label().is_some() => {
                Ok(other.as_label().unwrap_or_default().to_string())
            }
            other => Err(Error::Refused(format!(
                "{other} is not a key: a key is a field name or text. To keep two values \
                 together write a list, `[?a ?b]`, or name each, `{{:a ?a :b ?b}}`"
            ))),
        }
    }
    /// What takes the parts not named: the variable after `...`.
    fn rest(
        taken: &Syntax,
        name: &mut dyn FnMut(Option<&str>) -> Variable<Any>,
    ) -> Result<Variable<Any>, Error> {
        match taken {
            Syntax::Variable(rest) => Ok(name(Some(rest))),
            Syntax::Blank => Ok(name(None)),
            other => Err(Error::Unsupported(format!(
                "`... {other}` where a value stands: a variable takes the parts not named"
            ))),
        }
    }
    /// What a part of a pattern is walked by: [`walk`] outside a backtick,
    /// [`data`] inside one.
    type Inside =
        fn(&Syntax, &mut dyn FnMut(Option<&str>) -> Variable<Any>, Meant) -> Result<Pattern, Error>;
    /// The tuple, or the `list`, `items` are: `... ?run` after the first of them takes
    /// the ones after them, as one of the same kind, and the items written after that
    /// are the last of the tuple, `[?first ... ?between ?last]`.
    /// `... PATTERN` is a pattern each of those items matches, and each
    /// of its variables takes a tuple, `[?head ... [?id ?quantity]]`.
    fn sequence(
        node: &Syntax,
        mut items: Vec<&Syntax>,
        (list, inside): (bool, Inside),
        name: &mut dyn FnMut(Option<&str>) -> Variable<Any>,
        open: Meant,
    ) -> Result<Pattern, Error> {
        let mut last = Vec::new();
        let mut each = None;
        let run = match items.iter().position(|item| rest_of(item).is_some()) {
            Some(at) => {
                let taken = match rest_of(items[at]).unwrap_or(&Syntax::Blank) {
                    taken @ (Syntax::Variable(_) | Syntax::Blank) => Some(rest(taken, name)?),
                    pattern => {
                        each = Some(inside(pattern, name, open)?);
                        None
                    }
                };
                last = items.split_off(at + 1);
                if let Some(again) = last.iter().find(|item| rest_of(item).is_some()) {
                    return Err(Error::Refused(format!(
                        "{node}: `{again}` stands twice in a list: one run takes the items \
                         between its first and its last"
                    )));
                }
                items.truncate(at);
                taken
            }
            None => None,
        };
        let items = items
            .into_iter()
            .map(|item| inside(item, name, open))
            .collect::<Result<Vec<_>, Error>>()?;
        let tuple = match list {
            true => ListPattern::new(items),
            false => ListPattern::tuple(items),
        };
        let tuple = match (run, each) {
            (Some(run), _) => tuple.with_run(run),
            (None, Some(each)) => tuple.with_each(each),
            (None, None) => tuple,
        };
        Ok(match last.is_empty() {
            true => tuple,
            false => tuple.with_after(
                last.into_iter()
                    .map(|item| inside(item, name, open))
                    .collect::<Result<Vec<_>, Error>>()?,
            ),
        }
        .into())
    }
    /// The set `node`, whose members are the values of `entries`, is.
    fn members(
        node: &Syntax,
        entries: &[(Syntax, Syntax)],
        inside: Inside,
        name: &mut dyn FnMut(Option<&str>) -> Variable<Any>,
        open: Meant,
    ) -> Result<Pattern, Error> {
        // The empty set, `#{}`, has no member.
        let members: Vec<&Syntax> = if crate::select::is_empty_set(node) {
            Vec::new()
        } else {
            entries.iter().map(|(_, member)| member).collect()
        };
        if members
            .iter()
            .all(|member| matches!(member, Syntax::Constant(_)))
        {
            let values = members.iter().filter_map(|member| match member {
                Syntax::Constant(value) => Some(value.clone()),
                _ => None,
            });
            return Ok(Value::Composite(
                dialog_corpus::Composite::set(values).map_err(|error| refused("the set", error))?,
            )
            .into());
        }
        let mut parts = Vec::with_capacity(members.len());
        for member in members {
            parts.push(match rest_of(member) {
                Some(repeated) => SetPart::run(inside(repeated, name, open)?),
                None => SetPart::one(inside(member, name, open)?),
            });
        }
        Ok(match open {
            Meant::Built => Pattern::set_of(parts),
            Meant::Open | Meant::Closed => {
                Pattern::set(parts).map_err(|error| Error::SetPattern(node.to_string(), error))?
            }
        })
    }
    /// The pattern a form after a backtick is, `` `(app/greet ?who) ``: the
    /// value the form is ([`Syntax::value`]), where a variable is the value
    /// the rule binds it to and `_` any value. A map in it holds what it says
    /// and no more, read or written, so the pattern of a form fits what it
    /// makes.
    fn data(
        node: &Syntax,
        name: &mut dyn FnMut(Option<&str>) -> Variable<Any>,
        open: Meant,
    ) -> Result<Pattern, Error> {
        if !says_more(node) {
            return Ok(node.value()?.into());
        }
        let inside: Inside = data;
        Ok(match node {
            Syntax::Variable(variable) => name(Some(variable)).into(),
            Syntax::Blank => name(None).into(),
            Syntax::Tuple(items) => {
                sequence(node, items.iter().collect(), (false, inside), name, open)?
            }
            Syntax::Map(entries) if crate::select::is_set(node) => {
                members(node, entries, inside, name, open)?
            }
            Syntax::Map(entries) => {
                let mut held = Vec::with_capacity(entries.len());
                let mut others = None;
                for (at, value) in entries {
                    match at {
                        Syntax::Reference(dots) if dots == REST => {
                            others = Some(rest(value, name)?);
                        }
                        Syntax::Variable(_) | Syntax::Blank => {
                            return Err(Error::Unsupported(format!(
                                "the key {at} in {node}: a key of a map in a form after a \
                                 backtick is one it says"
                            )));
                        }
                        _ => {
                            // `(option ?x)` under a key marks an entry that
                            // may be missing. `(option 1)`, which nothing is
                            // filled in, is the list it is anywhere.
                            let value =
                                match crate::phase::option(value).is_some() && says_more(value) {
                                    true => walk(value, name, open)?,
                                    false => data(value, name, open)?,
                                };
                            held.push((crate::syntax::key(at)?, value));
                        }
                    }
                }
                let named = MapPattern::new(held).map_err(|error| refused("the struct", error))?;
                match others {
                    Some(others) => named.with_rest(others),
                    None => named,
                }
                .into()
            }
            Syntax::Application(..) if node.applies() == Some(QUASIQUOTE) => {
                return Err(Error::Unsupported(format!(
                    "{node} after another backtick: a variable in it would be the value of \
                     either; write the form it holds without the second backtick"
                )));
            }
            Syntax::Application(_, operand) if node.applies() == Some(TYPED) => {
                match operand.items.as_slice() {
                    [typed] => walk(typed, name, open)?,
                    _ => return Err(Error::Refused(format!("{node} types nothing"))),
                }
            }
            // `(... ?all)`: the list whose items `?all` takes.
            run if rest_of(run).is_some() => sequence(node, vec![run], (true, inside), name, open)?,
            Syntax::Application(operator, operand) => {
                let parts = operand.parts();
                let items = std::iter::once(&**operator).chain(parts.iter()).collect();
                sequence(node, items, (true, inside), name, open)?
            }
            Syntax::Said(..) => {
                return Err(Error::Unsupported(format!(
                    "{node} after a backtick, with a variable in it: what a form says of \
                     itself with `@` is not filled in"
                )));
            }
            Syntax::Constant(_) | Syntax::Reference(_) => node.value()?.into(),
        })
    }
    fn walk(
        node: &Syntax,
        name: &mut dyn FnMut(Option<&str>) -> Variable<Any>,
        open: Meant,
    ) -> Result<Pattern, Error> {
        let dots = |part: &Syntax| matches!(part, Syntax::Reference(symbol) if symbol == REST);
        Ok(match node {
            Syntax::Variable(variable) => name(Some(variable)).into(),
            Syntax::Blank => name(None).into(),
            Syntax::Constant(value) => value.clone().into(),
            // A set, a map with no names, is a value Dialog-DB keeps as a
            // set: its members each once, in an order of its own. A set
            // of constants is the value it is. A set that holds a
            // pattern parts a set: a member written alone holds exactly
            // one member, `... PATTERN` every member that fits it, and
            // the more specific part takes a member that fits two. Two
            // records that each name a key the other does not both hold
            // a member with the keys of both. Two parts written alike
            // are refused here, where the rule is written.
            Syntax::Map(entries) if crate::select::is_set(node) => {
                members(node, entries, walk, name, open)?
            }
            // The entry under `...` is the entries not named, as a
            // struct.
            Syntax::Map(entries) => {
                let named = MapPattern::new(
                    entries
                        .iter()
                        .filter(|(at, _)| !dots(at))
                        .map(|(at, value)| Ok((Value::String(key(at)?), walk(value, name, open)?)))
                        .collect::<Result<Vec<_>, Error>>()?,
                )
                .map_err(|error| refused("the struct", error))?;
                match entries.iter().find(|(at, _)| dots(at)) {
                    Some((_, taken)) => named.with_rest(rest(taken, name)?),
                    None if open == Meant::Open => named.with_rest(name(None)),
                    None => named,
                }
                .into()
            }
            // `[a b]` is the tuple of what it holds.
            Syntax::Tuple(items) => {
                sequence(node, items.iter().collect(), (false, walk), name, open)?
            }
            // `'(todo ?t)`: the form as data (`design-quote.md`), the
            // list its parts are ([`Syntax::value`]), so a `?t` in it is a
            // literal, matched as the form holds it, never bound.
            Syntax::Application(_, operand) if node.applies() == Some(QUOTE) => {
                match (operand.items.as_slice(), operand.terms.is_empty()) {
                    ([form], true) => form.value()?.into(),
                    _ => {
                        return Err(Error::Refused(format!(
                            "{node} quotes more than one form: a quote holds one form, and a \
                             list is `[1 2 3]`"
                        )));
                    }
                }
            }
            // `` `(todo ?t) ``: the same value, with what `?t` is bound to in
            // its place.
            Syntax::Application(_, operand) if node.applies() == Some(QUASIQUOTE) => {
                match (operand.items.as_slice(), operand.terms.is_empty()) {
                    ([held], true) => data(held, name, open)?,
                    _ => {
                        return Err(Error::Refused(format!(
                            "{node} holds more than one form: a backtick stands before one, \
                             and a list is `[1 2 3]`"
                        )));
                    }
                }
            }
            // A member that may be missing, `(option (text ?due))`: a
            // variable the engine knows may be absent by its type, which
            // the claim of the record gives.
            Syntax::Application(..) if crate::phase::option(node).is_some() => {
                let inner = crate::phase::option(node).unwrap_or(node);
                // A constant a rule about syntax put in for a variable is
                // there. An author's own is refused before
                // ([`crate::phase::marked`]).
                if crate::phase::marked::is_constant(inner) {
                    return walk(inner, name, open);
                }
                // A record a query reports its row as holds a column only
                // a field that may be missing binds as `(option ?c)`: the
                // record is built, never taken apart, so the member is of
                // any type, and left out where the column is absent. One a
                // read takes apart with no type is a value or absent.
                if let Syntax::Variable(variable) = inner {
                    let Variable::Variable {
                        name: Some(named), ..
                    } = name(Some(variable))
                    else {
                        return Err(Error::Refused(format!("{node} names no variable")));
                    };
                    return Ok(Pattern::Term(dialog_query::Term::<Any>::typed_var(
                        named.to_string(),
                        dialog_query::type_system::Type::Primitive(
                            dialog_query::type_system::Primitive::ANY,
                        ),
                    )));
                }
                if let Some((said, Syntax::Variable(variable))) = crate::phase::stating(inner)
                    && let Variable::Variable {
                        name: Some(named), ..
                    } = name(Some(variable))
                {
                    let kind = kind_of(&said)?.optional();
                    return Ok(Pattern::Term(Variable::<Any>::typed_var(
                        named.to_string(),
                        kind,
                    )));
                }
                let Some((word, Syntax::Variable(variable))) = crate::phase::typed(inner) else {
                    return Err(Error::Unsupported(format!(
                        "{node}: a member that may be missing is one variable, `(option ?x)`, \
                         or one read by its type, `(option (text ?x))`; a pattern for a member \
                         that may be missing is not kept by a stored rule"
                    )));
                };
                let Variable::Variable {
                    name: Some(named), ..
                } = name(Some(variable))
                else {
                    return Err(Error::Refused(format!("{node} names no variable")));
                };
                Pattern::Term(optional_member(word, named.to_string())?)
            }
            // One typed by a listing or a record, `(#[:done :todo] ?s)` or
            // `({:x text} ?r)`: a variable or a blank of just those values.
            Syntax::Application(..) if crate::phase::stating(node).is_some() => {
                let Some((said, inner)) = crate::phase::stating(node) else {
                    return Err(Error::Refused(format!("{node} types nothing")));
                };
                let hole = match inner {
                    Syntax::Variable(variable) => name(Some(variable)),
                    _ => name(None),
                };
                Pattern::Term(hole.with_kind(kind_of(&said)?))
            }
            // A member of a type, `(boolean ?done)` or `(entity _)`: a
            // variable or a blank of the type, which takes only a value
            // the type reads.
            Syntax::Application(..) if crate::phase::typed(node).is_some() => {
                let Some((word, inner)) = crate::phase::typed(node) else {
                    return Err(Error::Refused(format!("{node} types nothing")));
                };
                let hole = match inner {
                    Syntax::Variable(variable) => name(Some(variable)),
                    _ => name(None),
                };
                let Variable::Variable { name: named, .. } = hole else {
                    return Err(Error::Refused(format!("{node} types a constant")));
                };
                let named = named.map(|named| named.to_string());
                Pattern::Term(typed_member(word, named)?)
            }
            Syntax::Application(..) if node.applies() == Some(LIST) => {
                return Err(Error::Refused(list_in_place(node)));
            }
            Syntax::Application(..)
                if matches!(
                    node.applies(),
                    Some("sum" | "avg" | "count-distinct" | "collect")
                ) =>
            {
                return Err(Error::Unfolded(node.to_string()));
            }
            Syntax::Application(_, held)
                if matches!(node.applies(), Some("count" | "distinct" | "max" | "min"))
                    && matches!(held.items.as_slice(), [Syntax::Constant(_) | Syntax::Blank]) =>
            {
                let apply = node.applies().unwrap_or_default();
                return Err(crate::primitive::gathers_one(node, apply, &held.items[0]));
            }
            // Parentheses are not data without a quote, so no list is
            // written this way.
            Syntax::Application(..) | Syntax::Said(..) => {
                return Err(Error::Refused(format!(
                    "{node} where a value stands: parentheses are not data without a \
                     quote. A value of several items is `[1 2 3]`, and a form as data has a \
                     backtick before it, `` `(todo ?t) ``"
                )));
            }
            Syntax::Reference(name) => return Err(Error::Unquoted(name.clone())),
        })
    }
    walk(form, name, open)
}

/// The engine's type of the values of `said`, a claim's type.
pub(crate) fn kind_of(said: &Type) -> Result<ValueKind, Error> {
    match said {
        Type::Any => Ok(ValueKind::from(Primitive::ALL)),
        Type::Keyword => Ok(CorpusType::Entity.into()),
        Type::Enum(cases) => among(CorpusType::Entity.into(), cases),
        Type::Word(word) => {
            let corpus: CorpusType = serde_json::from_value(json!(type_uri(word)))
                .map_err(|error| refused("the type", error))?;
            Ok(ValueKind::from(corpus))
        }
        Type::Record(members) => {
            let members = members
                .iter()
                .map(|(name, field)| {
                    let kind = kind_of(&field.kind)?;
                    let kind = match field.optional {
                        true => kind.optional(),
                        false => kind,
                    };
                    Ok((Value::String(name.clone()), kind))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            ValueKind::record(members).map_err(|error| refused("the record", error))
        }
        Type::Keyed { .. } => Err(Error::Refused(format!(
            "{} is no type of one value: a keyed collection is read by its entries",
            said.form()
        ))),
    }
}

/// `kind`, an entity's, narrowed to the `cases` a listing names.
fn among<S: AsRef<str>>(
    kind: dialog_query::type_system::Type,
    cases: &[S],
) -> Result<dialog_query::type_system::Type, Error> {
    let entities = cases
        .iter()
        .map(|case| {
            format!("{}:", case.as_ref())
                .parse::<Entity>()
                .map_err(|error| refused("the case", error))
        })
        .collect::<Result<Vec<_>, _>>()?;
    kind.with_among(entities)
        .ok_or_else(|| Error::Refused("a listing of no case, which holds no value".into()))
}

/// A variable of a member that may be missing, of the type `word`: what
/// the engine reads an absent member by. One that is there is read as
/// [`typed_member`] reads it, a sized number through its size.
fn optional_member(word: &str, name: String) -> Result<Variable<Any>, Error> {
    if let Some(kind) = sized_number(word) {
        return Ok(Variable::<Any>::typed_var(name, kind.optional()));
    }
    Ok(match word {
        "text" => Variable::<Option<String>>::var(name).into(),
        "boolean" => Variable::<Option<bool>>::var(name).into(),
        "entity" => Variable::<Option<Entity>>::var(name).into(),
        "natural" => Variable::<Option<usize>>::var(name).into(),
        "integer" => Variable::<Option<i64>>::var(name).into(),
        "float" => Variable::<Option<f64>>::var(name).into(),
        "bytes" => Variable::<Option<Vec<u8>>>::var(name).into(),
        "symbol" => Variable::<Option<Relation>>::var(name).into(),
        other => {
            return Err(Error::Unsupported(format!(
                "a member of type {other} that may be missing"
            )));
        }
    })
}

/// The engine's type of the claim type `word`, written out.
fn engine_type(word: &str) -> Result<Json, Error> {
    let corpus: dialog_query::types::Type = serde_json::from_value(json!(type_uri(word)))
        .map_err(|error| refused("the type", error))?;
    serde_json::to_value(dialog_query::type_system::Type::from(corpus))
        .map_err(|error| refused("the type", error))
}

/// The engine's type of `word` where it is a sized number type, `natural8` to
/// `integer128`: a type reading every number through the size. `None`
/// for every other word.
pub(crate) fn sized_number(word: &str) -> Option<dialog_query::type_system::Type> {
    if !crate::phase::resolve::sized_number(word) {
        return None;
    }
    let corpus: dialog_query::types::Type =
        serde_json::from_value(json!(crate::primitive::type_uri(word))).ok()?;
    Some(dialog_query::type_system::Type::from(corpus))
}

/// A variable named `name`, or a blank where there is none, of the type
/// `word`: a member of a record pattern that takes only a value the type
/// reads. Of a sized number type it reads through the size: a record
/// built of it holds none of a value past the size's range, and a
/// record taken apart binds it to the member's value read so
/// (`dialog_query::Pattern`).
fn typed_member(word: &str, name: Option<String>) -> Result<Variable<Any>, Error> {
    if let Some(kind) = sized_number(word) {
        return Ok(match name {
            Some(name) => Variable::<Any>::typed_var(name, kind),
            None => Variable::<Any>::blank().with_kind(kind),
        });
    }
    fn of<T>(name: Option<String>) -> Variable<Any>
    where
        T: dialog_query::types::Typed,
        Variable<T>: Into<Variable<Any>>,
    {
        match name {
            Some(name) => Variable::<T>::var(name).into(),
            None => Variable::<T>::blank().into(),
        }
    }
    Ok(match crate::primitive::sized(word).0 {
        "text" => of::<String>(name),
        "boolean" => of::<bool>(name),
        "entity" => of::<Entity>(name),
        "natural" => of::<usize>(name),
        "integer" => of::<i64>(name),
        "float" => of::<f64>(name),
        "bytes" => of::<Vec<u8>>(name),
        "symbol" => of::<Relation>(name),
        other => {
            return Err(Error::Unsupported(format!(
                "a member of a record of the type {other}"
            )));
        }
    })
}

/// The engine's name of the formula `name`, as the JSON form of a premise
/// has it.
pub(crate) fn engine_name(name: &str) -> Result<&'static str, Error> {
    engine(name).ok_or_else(|| Error::unknown_formula(&format!("({name} …)"), name))
}

/// The engine's quotient, which the notation divides floats by
/// ([`Scope::arithmetic`]).
const QUOTIENT: &str = "math-quotient";

/// The engine's arithmetic other than its quotient, which the notation
/// computes on its operands as their claims read them
/// ([`Scope::arithmetic`]).
const ARITHMETIC: [&str; 7] = [
    "math-sum",
    "math-difference",
    "math-product",
    "math-modulo",
    "math-floor",
    "math-round",
    "math-truncate",
];

/// Dialog-DB's formulas a rule may name, each with its inputs: the
/// cells it reads, its value being `is`. A formula of one input takes it
/// as the part before the fields.
pub(crate) const ENGINE_FORMULAS: [(&str, &[&str]); 26] = [
    ("math-sum", &["of", "with"]),
    ("math-difference", &["of", "subtract"]),
    ("math-product", &["of", "times"]),
    ("math-quotient", &["of", "by"]),
    ("math-modulo", &["of", "by"]),
    ("math-floor", &["of"]),
    ("math-round", &["of"]),
    ("math-truncate", &["of"]),
    ("text-concatenate", &["first", "second"]),
    ("text-length", &["of"]),
    ("text-upper-case", &["of"]),
    ("text-lower-case", &["of"]),
    ("text-like", &["text", "pattern"]),
    ("text-suffix", &["of", "length"]),
    ("text-common-suffix-length", &["of", "with"]),
    ("text-from", &["value"]),
    ("boolean-and", &["left", "right"]),
    ("boolean-or", &["left", "right"]),
    ("boolean-not", &["value"]),
    ("float-parse", &["text"]),
    ("layer-memory", &["name"]),
    ("position", &["member", "after", "before"]),
    ("collection-member", &["of"]),
    ("collection-length", &["of"]),
    ("collection-concatenate", &["first", "second"]),
    ("collection-whole", &["of", "with"]),
];

/// The engine's partition of a list or a set by a pattern, as the lowering of
/// a rule about syntax names it. No name a document can write: an author says
/// a set pattern.
pub(crate) const PARTITION: &str = "collection partition";

/// [`PARTITION`] as one word: in the text of a lowered rule, which is read as
/// the partition there alone (`syntax_rules::quoted_as_nodes`), and as the
/// label the engine's premise applies. In a document an author writes it is a
/// formula there is none of.
pub(crate) const PARTITION_LABEL: &str = "collection-partition";

/// The engine's formulas that split the key of a tree's entry and the
/// separator of one of its spans. Each gives rows of several cells, as a
/// resolver does, and is written as one is: `({:of ?key} key-part {:kind
/// ?kind :text ?text})`.
pub(crate) const KEY_FORMULAS: [&str; 2] = ["key-part", "separator-part"];

/// The engine's own schema of `name`, one of its sources of rows ([`CELLS`]).
fn source_schema(name: &str) -> Option<Schema> {
    let engine = engine(name)?;
    let formula = FormulaQuery::registered()
        .into_iter()
        .find_map(|(known, schema)| (known == engine).then_some(schema));
    formula.or_else(|| {
        let blank = json!({ "assert": engine, "where": {} });
        let resolver: ResolverQuery = serde_json::from_value(blank).ok()?;
        Some(resolver.schema())
    })
}

/// The cells of each of the engine's sources of rows a premise names, the
/// resolvers ([`RESOLVERS`]) and [`KEY_FORMULAS`], by its short name: the
/// word of each cell's type, as the engine declares it.
static CELLS: LazyLock<BTreeMap<&'static str, BTreeMap<String, &'static str>>> =
    LazyLock::new(|| {
        RESOLVERS
            .into_iter()
            .chain(KEY_FORMULAS)
            .filter_map(|name| {
                let schema = source_schema(name)?;
                let cells = schema.iter().filter_map(|(cell, field)| {
                    let kind = field.content_type()?;
                    let word = [
                        ("text", CorpusType::String),
                        ("natural", CorpusType::UnsignedInt),
                        ("entity", CorpusType::Entity),
                        ("bytes", CorpusType::Bytes),
                        ("boolean", CorpusType::Boolean),
                    ]
                    .into_iter()
                    .find_map(|(word, one)| (*kind == ValueKind::from(one)).then_some(word))?;
                    Some((cell.to_string(), word))
                });
                Some((name, cells.collect()))
            })
            .collect()
    });

/// The cells of `name`, one of the engine's sources of rows ([`CELLS`]),
/// each with the word of its type, `of` among them, what it reads. `None`
/// for any other name.
pub(crate) fn cells(name: &str) -> Option<&'static BTreeMap<String, &'static str>> {
    CELLS.get(name)
}

/// The cell of the source of rows `name` ([`cells`]) that holds the entity of
/// the row itself, made of what is read and the row's place in it: `None`
/// where there is one row, and for any other name.
pub(crate) fn row_entity(name: &str) -> Option<&'static str> {
    match name {
        "tree-span" => Some("span"),
        "tree-entry" => Some("entry"),
        "key-part" | "separator-part" => Some("part"),
        _ => None,
    }
}

/// Whether a struct holds a variable, which a rule binds: a struct with
/// none is a value.
fn has_variable(form: &Syntax) -> bool {
    let mut held = Vec::new();
    form.variables(&mut held);
    !held.is_empty()
}

/// A constant as Dialog-DB reads it. `None` for what is not a constant.
fn constant(term: &Term, kind: Option<&str>) -> Result<Option<Json>, Error> {
    Ok(Some(match term {
        Term::Text(text) => json!({ "text:": text }),
        Term::Number(text) => number(text, kind)?,
        Term::Entity(uri) => json!({ "entity:": uri }),
        Term::Symbol(name) if name == "true" || name == "false" => json!(name == "true"),
        Term::Symbol(name) => return Err(Error::Unquoted(name.clone())),
        Term::Variable(_)
        | Term::Blank
        | Term::Formula(_)
        | Term::Struct(_)
        | Term::Fold { .. } => return Ok(None),
    }))
}

/// The value a term is, where it is one: a constant, or a struct with
/// no variable in it.
pub(crate) fn value(term: &Term, kind: Option<&str>) -> Result<Option<Value>, Error> {
    if let Term::Struct(form) = term {
        return Ok(shape(form, false, &mut |name| match name {
            Some(name) => Variable::var(name.to_string()),
            None => Variable::blank(),
        })?
        .as_value());
    }
    constant(term, kind)?
        .map(|constant| {
            serde_json::from_value(constant).map_err(|error| refused("the value", error))
        })
        .transpose()
}

/// The domain of a collection a field is every entry of, and what its
/// key is, as Dialog-DB says it.
fn collection(field: &Field) -> Option<(&str, &'static str)> {
    let (_, keyed) = field.key.as_ref()?;
    let (domain, _) = field.attribute.rsplit_once('/')?;
    Some((
        domain,
        match keyed {
            Keyed::Name => "dictionary",
            Keyed::Position => "sequence",
        },
    ))
}

/// The descriptor of the attribute a field reads or writes, as Dialog-DB
/// reads it.
pub(crate) fn descriptor(field: &Field) -> Result<AttributeDescriptor, Error> {
    serde_json::from_value(attribute(field, Role::Attribute)?)
        .map_err(|error| refused("the attribute", error))
}

/// What a field's attribute stands as: a concept field, which may
/// choose one of its claims by an elector, or an attribute on its own,
/// which a write and a rule's conclusion go by and which chooses
/// nothing.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Field,
    Attribute,
}

/// The attribute a field reads or writes, with its cardinality: `one`,
/// whose read is the newest claim and whose write succeeds it, or
/// `many`, every claim. A field written under neither is many: it holds
/// every value, as a relation does. Read as a concept field it carries
/// the elector it was written under, `max` or `min`, which chooses one
/// of the claims a cardinality-many attribute holds; an attribute on its
/// own carries none. A variant's cases are listed least first, so `min`
/// and `max` rank by them. A field that is every entry of a
/// collection reads the collection.
fn attribute(field: &Field, role: Role) -> Result<Json, Error> {
    let mut attribute = Map::new();
    match collection(field) {
        Some((domain, keyed)) => {
            attribute.insert("the".into(), json!({ "domain": domain, "keyed": keyed }));
        }
        None => {
            // The engine's own check of a relation, so a name it would
            // refuse is refused saying why.
            dialog_query::Relation::validate(&field.attribute)
                .map_err(|invalid| Error::Refused(invalid.to_string()))?;
            attribute.insert("the".into(), json!(field.attribute));
        }
    }
    if !field.listed.is_empty() {
        let cases: Vec<String> = field.listed.iter().map(|case| format!("{case}:")).collect();
        attribute.insert("as".into(), json!(cases));
    } else if let Some(kind) = &field.kind {
        attribute.insert("as".into(), json!(type_uri(kind)));
    }
    if field.optional {
        attribute.insert("optional".into(), json!(true));
    }
    let written = field.cardinality.as_deref();
    let (cardinality, pick) = match (field.pick.as_deref(), written) {
        (None, written) => (written.unwrap_or("many"), None),
        (Some("last"), None | Some("one")) => ("one", None),
        (Some("last"), Some(written)) => (written, Some("last")),
        (Some("all"), None | Some("many")) => ("many", None),
        (Some(elector), None | Some("many")) => ("many", Some(elector)),
        (Some(pick), Some(written)) => {
            return Err(Error::Refused(format!(
                "{} is read under `{pick}` and cardinality {written}: `{pick}` chooses among \
                 the claims of cardinality many",
                field.attribute
            )));
        }
    };
    attribute.insert("cardinality".into(), json!(cardinality));
    if let (Role::Field, Some(pick)) = (role, pick) {
        attribute.insert("pick".into(), json!(pick));
    }
    // A command that is written is the channel's by the concept it is of,
    // which is transient, not by `in:`. A read of the channel says so:
    // one that names no layer reads them all.
    match &field.layer {
        Some(_) if role == Role::Attribute && field.on_channel() => {}
        Some(Term::Entity(layer)) => {
            attribute.insert("in".into(), json!(layer));
        }
        Some(Term::Variable(_)) => {
            attribute.insert("in".into(), variable(&layered(field)));
        }
        Some(_) | None => {}
    }
    Ok(Json::Object(attribute))
}

/// The operand a field's layer variable stands under: `title/in`.
fn layered(field: &Field) -> String {
    format!("{}/in", field.label)
}

/// A field whose layer is a variable, beside a field named as that
/// variable's operand, `title/in`: the two would be one operand.
fn layer_operand(read: &Read) -> Result<(), Error> {
    for field in &read.fields {
        let operand = layered(field);
        if matches!(field.layer, Some(Term::Variable(_)))
            && read.fields.iter().any(|other| other.label == operand)
        {
            return Err(Error::Refused(format!(
                "{} has a field named {operand}, which is the layer of its field {}: the two \
                 would be one",
                read.domain, field.label
            )));
        }
    }
    Ok(())
}

/// The refusal of `field`, of a fact written or taken away with no condition,
/// whose value is none: what in it is none.
fn valueless(field: &Field, retract: bool) -> Error {
    let hole = match &field.term {
        Term::Variable(name) => Some(format!("?{name}")),
        Term::Blank => Some("_".to_string()),
        Term::Struct(written) => {
            let mut names = Vec::new();
            written.variables(&mut names);
            Some(
                names
                    .first()
                    .map_or("_".to_string(), |name| format!("?{name}")),
            )
        }
        _ => None,
    };
    let whole = matches!(&field.term, Term::Struct(_));
    Error::Refused(match hole {
        None => format!(
            "a write with no premise needs a value for {}",
            field.attribute
        ),
        Some(hole) if retract && whole => format!(
            "{hole} in the value says nothing, and what is taken away is named in full: write \
             each part as it is stored, or `_` in place of the whole value"
        ),
        Some(hole) if retract && hole == "_" => "`_` stands for the value of one entry, and what \
                                                 is taken away is named in full: write the value \
                                                 as it is stored"
            .to_string(),
        Some(hole) if retract => {
            format!("nothing says what {hole} is: write the value, or `_` for whatever is there")
        }
        Some(hole) if hole == "_" => "`_` is no value to store: write the value, or leave its \
                                      part out of a record that may go without"
            .to_string(),
        Some(hole) => format!(
            "nothing says what {hole} is: write the value, or find it by a condition in a rule, \
             `(rule (?it :name/of {hole}) (assert …))`"
        ),
    })
}

/// Facts with nothing left to bind: what a head with no premise says.
fn statement(read: &Read, retract: bool) -> Result<ConceptStatement, Error> {
    let entity = match constant(&read.entity, None)? {
        Some(Json::Object(tagged)) if tagged.contains_key("entity:") => tagged["entity:"]
            .as_str()
            .unwrap_or_default()
            .parse::<Entity>()
            .map_err(|error| refused("the entity", error))?,
        _ => {
            return Err(Error::Refused(format!(
                "a write with no premise needs its entity: {}",
                read.domain
            )));
        }
    };
    let mut with = Vec::new();
    whole(read, &BTreeSet::new())?;
    for field in &read.fields {
        if let Some(Term::Variable(layer)) = &field.layer {
            let layer = match syntax::unwritten(layer) {
                true => "_".to_string(),
                false => format!("?{layer}"),
            };
            return Err(Error::Refused(format!(
                "{} is written `:in {layer}`, and a write with no premise binds nothing: name \
                 its layer, `:in :session`, or read a variable for it in the write's premises",
                field.attribute
            )));
        }
        let value = match value(&field.term, field.kind.as_deref())? {
            Some(value) => value,
            // An optional field the write leaves out is not written.
            None if field.optional => continue,
            None => {
                return Err(valueless(field, retract));
            }
        };
        let mut written = attribute(field, Role::Attribute)?;
        // Optional is a concept's, not an attribute's.
        if let Some(written) = written.as_object_mut() {
            written.remove("optional");
        }
        // One entry of a collection is written under its key: the
        // attribute `domain/key`, of the collection's key shape. A
        // relation spelled as text takes no position for its name, so
        // the attribute is put in once the value is resolved.
        let mut entry = None;
        if let (Some((domain, keyed)), Some((key, _))) = (collection(field), &field.key) {
            let Term::Text(key) = key else {
                return Err(Error::Refused(format!(
                    "a write with no premise needs the key of its entry of {domain}, as text"
                )));
            };
            let keyed = match keyed {
                "dictionary" => dialog_query::Keyed::Dictionary,
                _ => dialog_query::Keyed::Sequence,
            };
            entry = Some(self::entry(domain, keyed, key)?);
            written["the"] = json!(format!("{domain}/entry"));
        }
        let descriptor: AttributeDescriptor =
            serde_json::from_value(written).map_err(|error| refused("the attribute", error))?;
        let mut attribution = descriptor
            .resolve(value)
            .map_err(|error| refused("the value", error))?;
        if let Some(entry) = entry {
            attribution.the = entry;
        }
        with.push(attribution);
    }
    if with.is_empty() {
        return Err(Error::Refused(format!("{} writes no field", read.domain)));
    }
    Ok(ConceptStatement { this: entity, with })
}

fn ground(head: &Head) -> Result<Step, Error> {
    match head {
        Head::Assert(read) => statement(read, false).map(Step::Assert),
        Head::Retract(read) => statement(read, true).map(Step::Retract),
        Head::Hold(read) => statement(read, false).map(Step::Issue),
        Head::Derive(read) => Err(Error::Unsupported(format!(
            "{} derived from no premise: Dialog-DB derives from at least one",
            read.domain
        ))),
        Head::Report(read) => Err(Error::Refused(format!(
            "a report of {} needs a premise",
            read.domain
        ))),
    }
}

/// Refuse a case written as a constant in `read` that its field's
/// listed type does not list: Dialog-DB stores whatever case it is
/// given. A retract is not refused it, so a claim written before can be
/// taken back; a case a variable is bound to is not known until the
/// rule runs.
fn unlisted(read: &Read) -> Result<(), Error> {
    for field in read.fields.iter().filter(|field| !field.listed.is_empty()) {
        let Term::Entity(entity) = &field.term else {
            continue;
        };
        let Some(case) = entity
            .strip_suffix(':')
            .filter(|case| !case.is_empty() && !case.contains(':'))
        else {
            continue;
        };
        if !field.listed.iter().any(|listed| listed == case) {
            let cases: Vec<String> = field.listed.iter().map(|case| format!(":{case}")).collect();
            return Err(Error::Refused(format!(
                "`:{case}` is not a case of {}, whose cases are [{}]",
                field.attribute,
                cases.join(" ")
            )));
        }
    }
    Ok(())
}

/// A write says every required field of what it writes. A field an expansion
/// added and no premise binds is one the author left out, and a concept
/// written in part is not the concept: a read through it would not find
/// what was written.
fn whole(read: &Read, bound: &BTreeSet<String>) -> Result<(), Error> {
    let named = read.named(bound);
    let unnamed = |term: &Term| matches!(term, Term::Variable(name) if crate::syntax::unwritten(name) && !bound.contains(name));
    let left_out: Vec<&str> = read
        .fields
        .iter()
        // An optional field a write leaves out is not written.
        .filter(|field| !field.optional)
        .filter(|field| {
            !named.contains(field) || field.key.as_ref().is_some_and(|(key, _)| unnamed(key))
        })
        .map(|field| field.attribute.as_str())
        .collect();
    if left_out.is_empty() {
        Ok(())
    } else {
        Err(Error::Refused(format!(
            "a write says every field, and this one leaves out {}: write the relation \
             itself to write part of it",
            left_out.join(", ")
        )))
    }
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The engine's spelling of a pattern, which a rule's cell holds. A whole
/// number past 64 bits in it is held by its digits, as one that is a cell of
/// its own is ([`decimal`]).
fn spelled(pattern: &Pattern) -> Result<Json, Error> {
    let pattern = pattern.map_terms(&|term| match term {
        dialog_query::Term::Constant(value) => match past_64_bits(value) {
            Some(number) => dialog_query::Term::Constant(number),
            None => term.clone(),
        },
        _ => term.clone(),
    });
    serde_json::to_value(&pattern).map_err(|error| refused("the pattern", error))
}

/// `value` by its digits, where it is a whole number past 64 bits, which no
/// JSON number is.
fn past_64_bits(value: &Value) -> Option<Value> {
    let held = match value {
        Value::UnsignedInt(natural) => u64::try_from(*natural).is_ok(),
        Value::SignedInt(integer) => {
            i64::try_from(*integer).is_ok() || u64::try_from(*integer).is_ok()
        }
        _ => true,
    };
    match held {
        true => None,
        false => Value::decimal(value.number()?).ok(),
    }
}

/// One Dialog-DB rule being put together: the names its variables go
/// by there, and its premises.
#[derive(Default)]
struct Scope {
    /// The name each variable goes by in Dialog-DB. A head's fields are
    /// its rule's variables there, so a variable a head field holds goes
    /// by the field's name, and every other by its own behind a `?`,
    /// which no field name has.
    names: BTreeMap<String, String>,
    when: Vec<Json>,
    unless: Vec<Json>,
    fresh: usize,
    /// Whether what is being compiled must not hold. A formula inside
    /// it cannot be lifted out: lifted, it would have to hold.
    negated: bool,
    /// The variables what must hold binds.
    bound: BTreeSet<String>,
    /// The variables only what must not hold names, seen so far.
    absent: BTreeSet<String>,
    /// The patterns that stand where a term does, each under the
    /// variable written in its place. The rest of the rule is written as
    /// JSON and read by Dialog-DB, and each pattern is put in where its
    /// variable stands once the rule is read.
    shapes: Vec<(String, Syntax, Pattern)>,
    /// The records a head builds, each from what its premises bind, under
    /// the field it concludes.
    built: Vec<(String, Pattern)>,
    /// Whether what is compiled is a report, which may ask a formula
    /// whose code is the notation's: anything else is a rule, which may
    /// not.
    asks: bool,
    /// The premises asking such a formula, each with its name, kept apart
    /// from [`when`](Self::when): they have no form as data.
    asked: Vec<(&'static str, DialogPremise)>,
    /// Whether what is compiled is a rule of the primitive forms, whose
    /// each fact is one attribute premise ([`rule_of`]): anything else
    /// reads a fact through a concept of its fields.
    facts: bool,
}

impl Scope {
    fn name(&mut self, name: &str) -> String {
        self.names
            .entry(name.to_string())
            .or_insert_with(|| format!("?{name}"))
            .clone()
    }

    fn fresh(&mut self) -> String {
        self.fresh += 1;
        format!("?[{}]", self.fresh)
    }

    /// `operand`, an operand of a quotient, as a variable of its own of
    /// `kind` that an `==` binds to it among the premises that must hold,
    /// whether the quotient must hold or must not: the quotient reads its
    /// operands through it, and so does the same quotient under `unless`.
    /// The `==` reads the operand through `kind`, every type but the
    /// natural and the integer ([`Self::quotient`]), so it reads a number
    /// as a float and divides floats (the maintainer, 2026-12-15: "it
    /// probably should be inferred as float even if it's / 2"), where the
    /// engine's own `math-quotient` divides two naturals as naturals. It
    /// passes every other value, an absent one too, as it is: it never
    /// leaves a row out, and a quotient of a value that is no number fails
    /// as it did. A blank stays as it is.
    fn operand(&mut self, operand: Json, kind: ValueKind) -> Result<Json, Error> {
        if operand == json!({ "?": {} }) {
            return Ok(operand);
        }
        let place = self.fresh();
        let typed = serde_json::to_value(
            dialog_query::Term::<dialog_query::types::Any>::typed_var(place.clone(), kind),
        )
        .map_err(|error| refused("the type", error))?;
        self.when
            .push(json!({ "assert": "==", "where": { "this": typed, "is": operand } }));
        Ok(variable(&place))
    }

    /// The one place arithmetic is compiled, written infix, `(+ ?x : 1)`,
    /// or by the engine's name, `([?x 1] math-sum ?r)`, where it
    /// must hold and where it must not: the engine's formula `selector` of
    /// `cells`, its operands by cell, that is `is`. Each operand of a
    /// quotient is read as a float ([`Self::operand`]), and what it makes
    /// is given as [`Self::made`] says. Every other operand is given as
    /// written: the check accepts arithmetic only of
    /// operands and a result read as one number type
    /// ([`crate::phase::view::arithmetic_misfit`]), so the scheme Dialog-DB's
    /// type inference types the formula's cells by is that type, and reads
    /// each as its claim does. A number written out among them is adapted
    /// by the engine to that type, `?n + 1.0` adding `1`.
    fn arithmetic(
        &mut self,
        selector: &str,
        cells: Vec<(String, Json)>,
        is: Json,
    ) -> Result<Json, Error> {
        let mut computed = Map::new();
        for (cell, operand) in cells {
            let operand = match selector {
                QUOTIENT => self.operand(operand, ValueKind::Primitive(Primitive::FRACTIONAL))?,
                _ => operand,
            };
            computed.insert(cell, operand);
        }
        computed.insert("is".into(), self.made(is));
        Ok(json!({ "assert": engine_name(selector)?, "where": computed }))
    }

    /// `is`, what arithmetic makes, as the formula is given it: where the
    /// arithmetic must hold and `is` is a variable an author wrote, a
    /// variable of its own that an `==` sets equal to it. Written infix,
    /// `(?r = (+ ?x : 1))`, arithmetic makes a variable of its own that an
    /// `==` sets equal to `?r`; by name, `([?x 1] math-sum ?r)`,
    /// it is given the same shape, so a stored rule of either, which
    /// reads back by name, compiles to the rule it was. A number written
    /// out, a blank, a variable of the compile's own and what must not
    /// hold are given as they are.
    fn made(&mut self, is: Json) -> Json {
        let named = is
            .get("?")
            .and_then(|variable| variable.get("name"))
            .and_then(Json::as_str)
            .is_some_and(|name| {
                !name
                    .strip_prefix("?[")
                    .and_then(|name| name.strip_suffix(']'))
                    .is_some_and(|number| number.chars().all(|c| c.is_ascii_digit()))
            });
        if self.negated || !named {
            return is;
        }
        let place = self.fresh();
        self.when.push(json!({
            "assert": "==",
            "where": { "this": is, "is": variable(&place) }
        }));
        variable(&place)
    }

    /// A quotient of `of` by `by` that is `is`, each as written: the
    /// engine's `math-quotient` of the two read as floats
    /// ([`Self::arithmetic`]), where a division by `by` is one at all. A
    /// zero divides nothing, of whatever type and however it reaches the
    /// divisor, written out, bound by `=` or read from data.
    ///
    /// Where the quotient must hold, the engine's own quotient of `1` by
    /// `by` as it is read is asked beside it: it answers of every divisor
    /// but a zero. The engine's quotient answers nothing of any zero by
    /// itself, but the premise is part of the rules stored. Inside what must
    /// not hold, which Dialog-DB negates as one proposition, no such
    /// premise can stand beside it: a zero written out makes a quotient
    /// that never holds, and a divisor a premise binds divides as a float
    /// there, which is what it divides as outside where the quotient is
    /// a number written out, an infinity being none. A quotient there by
    /// a divisor a premise binds, of a result that is anything else, is
    /// refused.
    fn quotient(
        &mut self,
        of: Json,
        by: (Option<&Term>, Json),
        is: (Option<&Term>, Json),
    ) -> Result<Json, Error> {
        let (by_term, by) = by;
        let (is_term, is) = is;
        let zero = by_term
            .map(|term| value(term, None))
            .transpose()?
            .flatten()
            .is_some_and(|divisor| divisor.same_number(&Value::UnsignedInt(0)));
        if self.negated {
            if zero {
                return Ok(json!({
                    "assert": engine_name(QUOTIENT)?,
                    "where": { "of": 1, "by": 0, "is": { "?": {} } }
                }));
            }
            let written = |term: Option<&Term>| {
                term.map(|term| value(term, None))
                    .transpose()
                    .map(|value| value.flatten())
            };
            let divisor = written(by_term)?;
            let result = written(is_term)?;
            let finite = matches!(
                result,
                Some(Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Decimal(_))
            ) || matches!(result, Some(Value::Float(float)) if float.is_finite());
            if divisor.is_none() && !finite {
                return Err(Error::Unsupported(unaskable_quotient(by_term, is_term)));
            }
        } else {
            // A zero written out is the whole zero however it is
            // written: `0.0` is the number `0`.
            let reciprocal = self.fresh();
            let divisor = if zero { json!(0) } else { by.clone() };
            self.when.push(json!({
                "assert": engine_name(QUOTIENT)?,
                "where": { "of": 1, "by": divisor, "is": variable(&reciprocal) }
            }));
        }
        self.arithmetic(QUOTIENT, vec![("of".into(), of), ("by".into(), by)], is)
    }

    /// The number `is`, written `text`, where a formula takes a number or
    /// makes a `kind`. Arithmetic computes with a whole number past 64 bits,
    /// which a rule holds by its digits ([`decimal`]), as it does with a
    /// smaller one. A formula that makes the one type `kind` holds no number
    /// so: there it is tied to a variable, as `(?k = 1.0e30)` ties it, and the
    /// tie stands among what must hold, where the formula is under `unless`
    /// too, since it is of a constant. A fraction of more digits than a float
    /// holds flows into arithmetic as it does into any float, as the float
    /// nearest it.
    fn number_given(&mut self, is: &Term, text: &str, kind: Option<&str>) -> Result<Json, Error> {
        let written = self.term(is, kind)?;
        if !is_decimal(&written) {
            return Ok(written);
        }
        if let Value::Decimal(number) = syntax::number(text)? {
            let float = number.to_f64();
            return match float.is_finite() {
                true => Ok(Json::from(float)),
                false => Err(Error::Refused(format!(
                    "{text} is past every number a formula computes with"
                ))),
            };
        }
        if kind.is_none() {
            return Ok(written);
        }
        let place = self.fresh();
        self.when.push(json!({
            "assert": "==",
            "where": { "this": variable(&place), "is": written }
        }));
        Ok(variable(&place))
    }

    /// `term`, an operand of the formula `engine`: what arithmetic computes
    /// with is a number as [`Self::number_given`] gives it.
    fn operand_given(&mut self, engine: &str, term: &Term) -> Result<Json, Error> {
        match term {
            Term::Number(text) if engine == QUOTIENT || ARITHMETIC.contains(&engine) => {
                self.number_given(term, text, None)
            }
            _ => self.term(term, None),
        }
    }

    fn body(&mut self, rule: &Rule) -> Result<(), Error> {
        self.bound = rule.bound();
        for premise in &rule.when {
            let compiled = self.premise(premise)?;
            // A premise asking a formula whose code is the notation's is
            // kept apart.
            if !compiled.is_null() {
                self.when.push(compiled);
            }
        }
        self.negated = true;
        for premise in &rule.unless {
            let compiled = self.premise(premise)?;
            self.unless.push(compiled);
        }
        self.negated = false;
        Ok(())
    }

    fn premise(&mut self, premise: &Premise) -> Result<Json, Error> {
        match premise {
            Premise::Read(read) => self.read(read),
            Premise::Formula(formula) => self.formula(formula, None),
        }
    }

    /// A term. An application of a formula is lifted into a premise of
    /// its own, and the term is the variable its value is bound to.
    fn term(&mut self, term: &Term, kind: Option<&str>) -> Result<Json, Error> {
        if let Some(constant) = constant(term, kind)? {
            return Ok(constant);
        }
        match term {
            // What must not hold binds nothing: Dialog-DB wants every
            // variable in it bound by what must hold, or blank.
            Term::Variable(name)
                if self.negated
                    && !self.bound.contains(name)
                    && !crate::syntax::unwritten(name) =>
            {
                Err(Error::Refused(format!(
                    "?{name} is in `unless` and no premise binds it: write `_` for \
                     anything at all"
                )))
            }
            // A field the author left out of a concept is anything at
            // all, so it is blank, which cannot say that two of them are
            // the same.
            Term::Variable(name) if self.negated && !self.bound.contains(name) => {
                if self.absent.insert(name.clone()) {
                    Ok(json!({ "?": {} }))
                } else {
                    Err(Error::Unsupported(format!(
                        "?{name} twice inside what must not hold, and nowhere else: Dialog-DB \
                         negates one proposition, whose own variables are blank"
                    )))
                }
            }
            Term::Variable(name) => Ok(variable(&self.name(name))),
            Term::Blank => Ok(json!({ "?": {} })),
            // In a rule of the primitive forms the record is the pattern
            // in the cell it was written in, a blank in it anything: the
            // record it says and no more, so that a constraint can build
            // it. A fact's value reads a record holding more
            // ([`Self::fact`]).
            Term::Struct(form) if self.facts && !self.negated => {
                let pattern = shape(form, false, &mut |name| match name {
                    Some(name) => Variable::var(self.name(name)),
                    None => Variable::blank(),
                })?;
                spelled(&pattern)
            }
            // What must not hold is one proposition, whose record is the
            // pattern in its cell.
            Term::Struct(form) if self.negated => {
                let form = self.members_tied(form)?;
                self.unmatched(&form, true)
            }
            Term::Struct(form) => {
                // A blank is a variable of its own here, which binds
                // what stood there and joins nothing, so that a row can
                // say it.
                let tied = self.members_tied(form)?;
                let pattern = shape(&tied, true, &mut |name| match name {
                    Some(name) => Variable::var(self.name(name)),
                    None => Variable::var(self.fresh()),
                })?;
                let place = self.fresh();
                self.shapes.push((place.clone(), form.clone(), pattern));
                Ok(variable(&place))
            }
            Term::Formula(formula) => {
                if self.negated {
                    return Err(Error::Unsupported(format!(
                        "({} …) inside what must not hold: Dialog-DB negates one proposition",
                        formula.name
                    )));
                }
                if TYPES.contains(&formula.name.as_str()) {
                    let subject = formula.subject.as_ref().ok_or_else(|| {
                        Error::Refused(format!("(:{}) types nothing", formula.name))
                    })?;
                    let subject = self.term(subject, Some(&formula.name))?;
                    self.when.push(json!({
                        "assert": "type",
                        "where": { "of": subject, "is": crate::phase::engine::kind_json(&formula.name)? }
                    }));
                    return Ok(subject);
                }
                let result = variable(&self.fresh());
                let lifted = self.formula(formula, Some(result.clone()))?;
                self.when.push(lifted);
                Ok(result)
            }
            Term::Fold { apply, .. } => Err(Error::Refused(format!(
                "({apply} …) gathers in what a rule or a query concludes, and after `=`, as in `(?all = ({apply} ?each))`: not here"
            ))),
            _ => Err(Error::Refused("not a term".into())),
        }
    }

    fn read(&mut self, read: &Read) -> Result<Json, Error> {
        // What must not hold together is one read of its entity.
        if self.facts && !(self.negated && read.fields.len() > 1) {
            return match read.fields.as_slice() {
                [field] => self.fact(read, field),
                _ => Err(Error::Refused(format!(
                    "{} is read as several facts at once: a rule's fact is one",
                    read.domain
                ))),
            };
        }
        // A fact that asks whether it was deduced is the engine's
        // attribute premise of its relation, which asks it ([`Self::fact`]).
        if let Some(field) = read.fields.iter().find(|field| field.deduced.is_some()) {
            return match read.fields.as_slice() {
                [field] => self.fact(read, field),
                _ => Err(Error::Refused(format!(
                    "{} is read asking whether it was deduced beside other fields: a read that \
                     asks it is of one fact",
                    field.attribute
                ))),
            };
        }
        layer_operand(read)?;
        if let [field] = read.fields.as_slice()
            && field.optional
        {
            return self.optional(read, field);
        }
        let mut with = Map::new();
        let mut terms = Map::new();
        terms.insert("this".into(), self.term(&read.entity, None)?);
        for field in &read.fields {
            let mut term = match (&field.term, field.kind.as_deref()) {
                // The field's attribute says its type, not which cases the
                // read asks for.
                (Term::Variable(_) | Term::Blank, kind) if field.only.is_some() => {
                    self.typed(&field.term, kind, field.only.as_ref())?
                }
                (term, kind) => self.term(term, kind)?,
            };
            if let Some((key, _)) = &field.key {
                term = json!({ "the": self.term(key, None)?, "is": term });
            }
            if with
                .insert(field.label.clone(), attribute(field, Role::Field)?)
                .is_some()
            {
                return Err(Error::Refused(format!(
                    "{} names {} twice",
                    read.domain, field.label
                )));
            }
            terms.insert(field.label.clone(), term);
            if let Some(layer @ Term::Variable(_)) = &field.layer {
                terms.insert(layered(field), self.term(layer, None)?);
            }
        }
        Ok(json!({ "assert": { "with": with }, "where": terms }))
    }

    /// One fact of a rule of the primitive forms, `(layer claim-one {:the
    /// … :of … :is …})`, as the engine's attribute premise of its relation
    /// (`rust/dialog-query/src/proposition/attribute.rs`): its relation,
    /// its cardinality, the elector a `claim-max` or `claim-min` chooses
    /// its claim by, whether it may be missing, its entity, its value,
    /// typed where it is written so, `(boolean ?done)`, the layer it
    /// names (`:channel` as any other, `_` for any) and whether it asks
    /// for deduced facts.
    ///
    /// A value that is a record is the pattern in the premise's value: it
    /// takes a record holding the members it names and any more, and a
    /// typed member, `(boolean ?done)`, takes only a value of its type. A
    /// fact of a keyed collection's entry reads the
    /// collection by the entry's key, `key`.
    fn fact(&mut self, read: &Read, field: &Field) -> Result<Json, Error> {
        let described = attribute(field, Role::Field)?;
        let mut head = Map::new();
        match collection(field) {
            Some((domain, keyed)) => {
                head.insert("the".into(), json!({ "domain": domain, "keyed": keyed }));
            }
            None => {
                head.insert("the".into(), json!({ "symbol:": field.attribute }));
            }
        }
        match described.get("pick").and_then(Json::as_str) {
            Some(pick) => {
                let aggregate: dialog_query::selective::Selective =
                    pick.parse().map_err(|error| refused("the pick", error))?;
                let listed = field
                    .listed
                    .iter()
                    .map(|case| {
                        format!("{case}:")
                            .parse()
                            .map(Value::Entity)
                            .map_err(|error| refused("the case", error))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                head.insert("cardinality".into(), json!("one"));
                head.insert(
                    "pick".into(),
                    serde_json::to_value(dialog_query::selective::Ranking::new(aggregate, listed))
                        .map_err(|error| refused("the pick", error))?,
                );
            }
            None => {
                head.insert(
                    "cardinality".into(),
                    described
                        .get("cardinality")
                        .cloned()
                        .unwrap_or(json!("many")),
                );
            }
        }
        if field.optional {
            head.insert("optional".into(), json!(true));
        }
        let mut terms = Map::new();
        terms.insert("of".into(), self.term(&read.entity, None)?);
        if let Some((key, _)) = &field.key {
            terms.insert("key".into(), self.term(key, None)?);
        }
        let is = match (&field.term, field.kind.as_deref()) {
            (Term::Variable(_) | Term::Blank, kind) if kind.is_some() || field.only.is_some() => {
                self.typed(&field.term, kind, field.only.as_ref())?
            }
            (Term::Number(_), Some(kind)) if crate::phase::claim::number(kind) => {
                self.tied(&field.term, kind)?
            }
            // A record read takes the members it names, and any more,
            // `... _` written or not: a record in a fact pattern is open
            // by default. A record built (`==`, a write, `entity-from`)
            // is closed.
            (Term::Struct(form), _) => {
                let form = &self.members_tied(form)?;
                let pattern = shape(form, true, &mut |name| match name {
                    Some(name) => Variable::var(self.name(name)),
                    None => Variable::blank(),
                })?;
                spelled(&pattern)?
            }
            (term, kind) => self.term(term, kind)?,
        };
        terms.insert("is".into(), is);
        match &field.layer {
            Some(Term::Entity(layer)) => {
                terms.insert("in".into(), json!({ "entity:": layer }));
            }
            Some(layer) => {
                terms.insert("in".into(), self.term(layer, None)?);
            }
            None => {}
        }
        match &field.deduced {
            None | Some(Term::Blank) => {}
            Some(Term::Symbol(word)) if word == "true" || word == "false" => {
                terms.insert("deduced".into(), json!(word == "true"));
            }
            Some(deduced @ Term::Variable(_)) => {
                terms.insert("deduced".into(), self.term(deduced, None)?);
            }
            Some(other) => {
                return Err(Error::Refused(format!(
                    "{} asks `:deduced` {other:?}: it is true, false or a variable",
                    field.attribute
                )));
            }
        }
        Ok(json!({ "assert": head, "where": terms }))
    }

    /// `number`, a number written out in a read of a claim of `kind`, as the
    /// variable of that type an `==` ties to it: `(?p :a/i 4)` is the rule
    /// `(?p :a/i ?x) (?x = 4)`, which finds every stored number `kind` reads
    /// as 4 (#1592). The `==` stands among the premises that must hold, a
    /// read under `unless` included, whose variables they bind.
    fn tied(&mut self, number: &Term, kind: &str) -> Result<Json, Error> {
        let mut place = variable(&self.tie(number)?);
        if let Some(variable) = place.get_mut("?").and_then(Json::as_object_mut) {
            variable.insert("type".into(), engine_type(kind)?);
        }
        Ok(place)
    }

    /// The variable of the compile's own an `==` ties to `number`.
    fn tie(&mut self, number: &Term) -> Result<String, Error> {
        let place = self.fresh();
        let is = self.term(number, None)?;
        self.when.push(json!({
            "assert": "==",
            "where": { "this": variable(&place), "is": is }
        }));
        Ok(place)
    }

    /// `form`, a record read, with each number typed by its member, `{:n
    /// (integer 4)}`, tied to a variable of the member's type, `{:n (integer
    /// ?v)}`, as one in a fact's value is ([`Self::tied`]).
    fn members_tied(&mut self, form: &Syntax) -> Result<Syntax, Error> {
        if let Some((word, number)) = crate::phase::typed_number(form) {
            let place = self.tie(&crate::primitive::term(number)?)?;
            // The name a pattern's variable goes by here begins with the
            // `?` that `name` gives it.
            let place = place.strip_prefix('?').unwrap_or(&place).to_string();
            self.bound.insert(place.clone());
            return Ok(crate::phase::apply(word, vec![Syntax::Variable(place)]));
        }
        Ok(match form {
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), self.members_tied(value)?)))
                    .collect::<Result<_, Error>>()?,
            ),
            Syntax::Tuple(items) => Syntax::Tuple(
                items
                    .iter()
                    .map(|item| self.members_tied(item))
                    .collect::<Result<_, Error>>()?,
            ),
            other => other.clone(),
        })
    }

    /// `term`, a variable or a blank, as the engine's term of the claim
    /// type `kind`: what a read of a fact's value binds, read through
    /// the claim's type, or as `only` says it where that says more.
    fn typed(
        &mut self,
        term: &Term,
        kind: Option<&str>,
        only: Option<&Type>,
    ) -> Result<Json, Error> {
        let mut term = self.term(term, kind)?;
        let kind = match (only, kind) {
            (Some(only), _) => kind_of(only)?,
            (None, Some(word)) => kind_of(&Type::Word(word.to_string()))?,
            (None, None) => return Ok(term),
        };
        let kind = serde_json::to_value(kind).map_err(|error| refused("the type", error))?;
        if let Some(variable) = term.get_mut("?").and_then(Json::as_object_mut) {
            variable.insert("type".into(), kind);
        }
        Ok(term)
    }

    /// A read of one field that may be missing, `(option ?due)`, on its
    /// own: Dialog-DB's optional attribute read, a left join of the
    /// entity with the field's claims, which binds the value absent where
    /// the entity has none (`Proposition::OptionalAttribute`,
    /// `rust/dialog-query/src/optional.rs`). As a field of a concept read
    /// it would be a read of no required field, which Dialog-DB refuses
    /// (`TypeError::EmptyConcept`), so a rule could not read a value that
    /// may be missing unless it read another of the same entity in the
    /// same form.
    fn optional(&mut self, read: &Read, field: &Field) -> Result<Json, Error> {
        let unsupported = |what: &str| {
            Err(Error::Unsupported(format!(
                "{} {what}, read where it may be missing: an optional read on its own is of one \
                 attribute, on any layer or a named one",
                field.attribute
            )))
        };
        if field.key.is_some() {
            return unsupported("is every entry of a collection");
        }
        if matches!(field.pick.as_deref(), Some(pick) if pick != "last" && pick != "all") {
            return unsupported("chooses its claim by an elector");
        }
        let described = attribute(field, Role::Attribute)?;
        let mut head = Map::new();
        head.insert("the".into(), json!({ "symbol:": field.attribute }));
        head.insert(
            "cardinality".into(),
            described
                .get("cardinality")
                .cloned()
                .unwrap_or(json!("many")),
        );
        head.insert("optional".into(), json!(true));
        let mut terms = Map::new();
        terms.insert("of".into(), self.term(&read.entity, None)?);
        // Its value is typed as the claim reads it, so the check and the
        // engine compare it with the value's other reads (#1077); the
        // engine reads it as that type or missing. The head takes no `as`:
        // an older build's rule decoding refuses a field it does not know.
        let is = match (&field.term, field.kind.as_deref()) {
            (Term::Variable(_) | Term::Blank, kind) if kind.is_some() || field.only.is_some() => {
                self.typed(&field.term, kind, field.only.as_ref())?
            }
            (Term::Number(_), Some(kind)) if crate::phase::claim::number(kind) => {
                self.tied(&field.term, kind)?
            }
            (term, kind) => self.term(term, kind)?,
        };
        terms.insert("is".into(), is);
        match &field.layer {
            None => {}
            Some(Term::Entity(layer)) if !field.on_channel() => {
                terms.insert("in".into(), json!({ "entity:": layer }));
            }
            // Every layer, said: the engine tells it from no layer said.
            Some(Term::Blank) => {
                terms.insert("in".into(), json!({ "?": {} }));
            }
            // Each layer, or none: a layer no other premise names, as the
            // notation names it, which this read alone binds.
            Some(layer @ Term::Variable(name)) if syntax::unwritten(name) => {
                terms.insert("in".into(), self.term(layer, None)?);
            }
            Some(_) => return unsupported("is read on a layer a variable or a command names"),
        }
        Ok(json!({ "assert": head, "where": terms }))
    }

    /// A side of an equality. A record there is the record it says and no
    /// more, as in a rule of the primitive forms, so that the equality can
    /// build it: `(?h = {:a 1})` binds `?h`. Under `unless` it is that record
    /// too: what is not equal to it is what `=` does not hold of.
    fn side(&mut self, term: &Term) -> Result<Json, Error> {
        match term {
            Term::Struct(form) if !self.facts && !self.negated => {
                let pattern = shape(form, false, &mut |name| match name {
                    Some(name) => Variable::var(self.name(name)),
                    None => Variable::var(self.fresh()),
                })?;
                let place = self.fresh();
                self.shapes.push((place.clone(), form.clone(), pattern));
                Ok(variable(&place))
            }
            Term::Struct(form) if self.negated => self.unmatched(form, false),
            other => self.term(other, None),
        }
    }

    /// `form` as the pattern of what must not hold, `open` as [`shape`] has
    /// it: a blank in it anything, and each of its variables one the premises
    /// that must hold bind.
    fn unmatched(&mut self, form: &Syntax, open: bool) -> Result<Json, Error> {
        let bound = self.bound.clone();
        let mut unbound = Vec::new();
        let pattern = shape(form, open, &mut |name| match name {
            Some(name) if bound.contains(name) => Variable::var(self.name(name)),
            Some(name) => {
                unbound.push(name.to_string());
                Variable::blank()
            }
            None => Variable::blank(),
        })?;
        if let Some(name) = unbound.first() {
            return Err(Error::Refused(format!(
                "?{name} is in `unless` and no premise binds it: write `_` for anything at all"
            )));
        }
        spelled(&pattern)
    }

    /// A formula as a premise. `result` is the variable its value goes
    /// to when it stands where a term does; otherwise its `:is` field
    /// says.
    fn formula(&mut self, formula: &Formula, result: Option<Json>) -> Result<Json, Error> {
        if let Some(asked) = crate::supplied::named(&formula.name) {
            return self.ask(asked, formula, result);
        }
        let name = formula.name.as_str();
        let missing = |what: &str| Error::Refused(format!("({name} …) has no {what}"));
        let subject = || formula.subject.as_ref().ok_or_else(|| missing("subject"));
        match name {
            "<" | "<=" | ">" | ">=" if result.is_some() => Err(Error::Refused(format!(
                "({name} …) is a check, and a check has no value"
            ))),
            "<" | "<=" | ">" | ">=" => {
                let of = self.term(subject()?, None)?;
                let with =
                    self.term(formula.at("").ok_or_else(|| missing("second part"))?, None)?;
                Ok(json!({ "assert": name, "where": { "of": of, "with": with } }))
            }
            // `(:entity-from {:of {:relation … :payload …} :is ?e})`: the
            // engine's `entity-from` of the record. A record is built
            // from what the rule binds, the record it says and no more:
            // in a rule of the primitive forms the formula's cell holds
            // its pattern; elsewhere the record stands there as a
            // variable, and the engine's equality with its pattern builds
            // it ([`Self::equalities`]).
            "entity-from" => {
                if self.negated {
                    return Err(Error::Unsupported(
                        "`entity-from` inside what must not hold: Dialog-DB negates one \
                         proposition"
                            .into(),
                    ));
                }
                let of = match subject()? {
                    // In a rule of the primitive forms the record is the
                    // pattern in the formula's cell.
                    Term::Struct(form) if self.facts => {
                        let pattern = shape(form, false, &mut |name| match name {
                            Some(name) => Variable::var(self.name(name)),
                            None => Variable::var(self.fresh()),
                        })?;
                        spelled(&pattern)?
                    }
                    Term::Struct(form) => {
                        let pattern = shape(form, false, &mut |name| match name {
                            Some(name) => Variable::var(self.name(name)),
                            None => Variable::var(self.fresh()),
                        })?;
                        let place = self.fresh();
                        self.shapes.push((place.clone(), form.clone(), pattern));
                        variable(&place)
                    }
                    other => self.term(other, None)?,
                };
                let is = match (&result, formula.at("is")) {
                    (Some(result), None) => result.clone(),
                    (None, Some(is)) => self.term(is, None)?,
                    _ => return Err(missing("`:is` field, or a place where its value stands")),
                };
                Ok(json!({ "assert": "entity/from", "where": { "of": of, "is": is } }))
            }
            // `(:coalesce {:source ?found :fallback ?none :is ?rows})`: the
            // engine's `coalesce`, `is:` the source where it has a value
            // and the fallback where it is absent. `as:` is the type of what
            // it gives, and `cases:` which it lists: a row it gives another
            // is no match.
            "coalesce" if result.is_none() => {
                let mut cells = Map::new();
                let only = match formula.at("cases") {
                    Some(Term::Struct(said)) => Some(Type::of_cell(said)?),
                    _ => None,
                };
                for cell in ["source", "fallback", "is"] {
                    let term = formula
                        .at(cell)
                        .ok_or_else(|| missing(&format!("`:{cell}` field")))?;
                    let term = match (cell, term, formula.at("as")) {
                        ("is", _, Some(Term::Symbol(kind))) => {
                            self.typed(term, Some(kind), only.as_ref())?
                        }
                        ("is", _, None) if only.is_some() => {
                            self.typed(term, None, only.as_ref())?
                        }
                        // The engine's cells hold no pattern: an equality
                        // builds the list, the map or the set from what the
                        // rule binds, that and no more, and its variable
                        // stands here.
                        ("source" | "fallback", Term::Struct(form), _) if !self.negated => {
                            let pattern = concluded(form, &mut |name| match name {
                                Some(name) => Variable::var(self.name(name)),
                                None => Variable::var(self.fresh()),
                            })?;
                            let place = self.fresh();
                            if self.facts {
                                self.when.push(json!({
                                    "assert": "==",
                                    "where": { "this": variable(&place), "is": spelled(&pattern)? }
                                }));
                            } else {
                                self.shapes.push((place.clone(), form.clone(), pattern));
                            }
                            variable(&place)
                        }
                        _ => self.term(term, None)?,
                    };
                    cells.insert(cell.into(), term);
                }
                Ok(json!({ "assert": "coalesce", "where": cells }))
            }
            // The engine's partition of a list or a set, `:of ?effects :by
            // [:assert _] :match ?asserts :rest ?others`. `:by` is a pattern,
            // written here and never a value read as one, and its variables
            // are its own: none of them is a variable of the rule.
            PARTITION_LABEL if result.is_none() => {
                let by = match formula.at("by").ok_or_else(|| missing("`:by` field"))? {
                    Term::Struct(form) => {
                        // A record of the pattern is read as a record is
                        // where the rule stands: open, but in a rule of
                        // the primitive forms, which says `...` where it
                        // is.
                        spelled(&shape(form, !self.facts, &mut |name| match name {
                            Some(name) => Variable::var(name.to_string()),
                            None => Variable::blank(),
                        })?)?
                    }
                    Term::Formula(_) | Term::Fold { .. } => {
                        return Err(Error::Refused(format!(
                            "({name} …): `:by` is a pattern, the one every member that fits \
                             it is told by, and not a value computed"
                        )));
                    }
                    Term::Variable(_) | Term::Blank => json!({ "?": {} }),
                    other => self.term(other, None)?,
                };
                let of = match (formula.at("of"), &formula.subject) {
                    (Some(of), _) | (None, Some(of)) => self.term(of, None)?,
                    (None, None) => return Err(missing("`:of` field")),
                };
                let mut cells = Map::new();
                cells.insert("of".into(), of);
                cells.insert("by".into(), by);
                for cell in ["match", "rest"] {
                    let term = match formula.at(cell) {
                        Some(term) => self.term(term, None)?,
                        None => json!({ "?": {} }),
                    };
                    cells.insert(cell.into(), term);
                }
                Ok(json!({ "assert": "collection/partition", "where": cells }))
            }
            "value" | "==" if result.is_none() => {
                let this = subject()?;
                let is = formula.at("is").ok_or_else(|| missing("`:is` field"))?;
                // A pattern set equal to `_` is compared with it, as in a
                // rule: read into a variable of its own, neither would give
                // the other a value.
                let facts = self.facts;
                self.facts |= *this == Term::Blank || *is == Term::Blank;
                let this = self.side(this);
                let is = self.side(is);
                self.facts = facts;
                Ok(json!({ "assert": "==", "where": { "this": this?, "is": is? } }))
            }
            kind if TYPES.contains(&kind) && result.is_none() => {
                let of = self.term(subject()?, Some(kind))?;
                // The engine reads a type check's type as a variable of
                // that type carries it, not by its name.
                let is = match formula.at("cases") {
                    Some(Term::Struct(said)) => {
                        crate::phase::engine::listed_json(&Type::of_cell(said)?)?
                    }
                    _ => crate::phase::engine::kind_json(kind)?,
                };
                Ok(json!({ "assert": "type", "where": { "of": of, "is": is } }))
            }
            // A read of a tree's node, or of a key's parts, by its cells:
            // a cell not named, or given to `_`, is not read, and the two
            // are one rule. A formula of the engine says each cell all the
            // same, and a resolver none it does not read.
            source if cells(source).is_some() && result.is_none() => {
                let of = match (&formula.subject, formula.at("of")) {
                    (Some(of), _) | (None, Some(of)) => self.term(of, None)?,
                    (None, None) => return Err(missing("`:of` field")),
                };
                let mut terms = Map::from_iter([("of".to_string(), of)]);
                for cell in cells(source).into_iter().flat_map(BTreeMap::keys) {
                    match formula.at(cell) {
                        _ if cell == "of" => {}
                        Some(term) if !matches!(term, Term::Blank) => {
                            terms.insert(cell.clone(), self.term(term, None)?);
                        }
                        _ if KEY_FORMULAS.contains(&source) => {
                            terms.insert(cell.clone(), self.term(&Term::Blank, None)?);
                        }
                        _ => {}
                    }
                }
                Ok(json!({ "assert": engine_name(source)?, "where": terms }))
            }
            // One of Dialog-DB's own formulas, by its name: its parts
            // are its cells, the one written before the fields
            // its one input, and `is:` its value.
            engine if ENGINE_FORMULAS.iter().any(|(known, _)| *known == engine) => {
                let inputs = ENGINE_FORMULAS
                    .iter()
                    .find_map(|(known, inputs)| (*known == engine).then_some(*inputs))
                    .unwrap_or_default();
                let mut cells = Map::new();
                if let Some(subject) = &formula.subject {
                    // `:of` is read as the part before the fields,
                    // as a line's is.
                    let input = match inputs {
                        [input] => Some(*input),
                        _ => inputs.iter().find(|input| **input == "of").copied(),
                    };
                    let Some(input) = input else {
                        return Err(Error::Refused(format!(
                            "({name} …) takes {}: give them as a record, `{{{}}}`",
                            inputs.join(", "),
                            inputs
                                .iter()
                                .map(|input| format!(":{input} ?{input}"))
                                .collect::<Vec<_>>()
                                .join(" ")
                        )));
                    };
                    let term = self.operand_given(engine, subject)?;
                    cells.insert(input.to_string(), term);
                }
                for (label, term) in &formula.labelled {
                    if label == "is" {
                        continue;
                    }
                    if !inputs.contains(&label.as_str()) {
                        return Err(Error::Refused(format!(
                            "({name} …) has no input `{label}`: it takes {}",
                            inputs.join(", ")
                        )));
                    }
                    let term = self.operand_given(engine, term)?;
                    cells.insert(label.clone(), term);
                }
                if let Some(missing) = inputs.iter().find(|input| !cells.contains_key(**input)) {
                    return Err(Error::Refused(format!(
                        "({name} …) is given no `{missing}`: it takes {}",
                        inputs.join(", ")
                    )));
                }
                let is = match (&result, formula.at("is")) {
                    (Some(_), Some(_)) => {
                        return Err(Error::Refused(format!(
                            "({name} …) stands for its value and says `is:` as well"
                        )));
                    }
                    (Some(result), None) => result.clone(),
                    // A number written out is one of the type the formula
                    // makes: the length `2.0` is `2`.
                    (None, Some(is @ Term::Number(text))) => {
                        self.number_given(is, text, crate::phase::view::number_type_made(engine))?
                    }
                    (None, Some(is)) => self.term(is, None)?,
                    (None, None) => return Err(missing("`:is` field")),
                };
                if engine == QUOTIENT
                    && let (Some(of), Some(by)) = (cells.remove("of"), cells.remove("by"))
                {
                    return self.quotient(of, (formula.at("by"), by), (formula.at("is"), is));
                }
                if ARITHMETIC.contains(&engine) {
                    return self.arithmetic(engine, cells.into_iter().collect(), is);
                }
                cells.insert("is".into(), is);
                Ok(json!({ "assert": engine_name(engine)?, "where": cells }))
            }
            _ => Err(Error::Unsupported(format!(
                "the formula {name}: this proof of concept knows < <= > >= == :value, the types \
                 and Dialog-DB's formulas by name, {}",
                ENGINE_FORMULAS
                    .iter()
                    .map(|(name, _)| *name)
                    .collect::<Vec<_>>()
                    .join(" ")
            ))),
        }
    }

    /// A premise asking `name`, a formula whose code is the notation's,
    /// kept in [`asked`](Self::asked): `Json::Null` stands in its place.
    fn ask(
        &mut self,
        name: &'static str,
        formula: &Formula,
        result: Option<Json>,
    ) -> Result<Json, Error> {
        if name == crate::supplied::ANALYZE {
            return Err(Error::Unsupported(format!(
                "({name} …) is not asked by a document yet: its `forms:` is a list of a \
                 document's trees, and how a document gives one is for the maintainer to \
                 decide: nothing gathers rows into an ordered list, and quoting gives the \
                 forms a document writes, not those of a text it reads"
            )));
        }
        if !self.asks {
            return Err(Error::Refused(format!(
                "({name} …) is asked in a `query` alone: a rule is stored and read back from its \
                 body, and Dialog-DB refuses a rule holding a formula whose code is the \
                 notation's; a write's premises and a view's layer are rules"
            )));
        }
        if result.is_some() {
            return Err(Error::Refused(format!(
                "({name} …) gives rows, and stands as a premise, not where a value does"
            )));
        }
        if self.negated {
            return Err(Error::Unsupported(format!(
                "({name} …) inside what must not hold"
            )));
        }
        if formula.subject.is_some() {
            return Err(Error::Refused(format!(
                "({name} …) has a part that is no field, and takes fields alone: `:{}`",
                match name {
                    crate::supplied::EXPAND => "tree",
                    _ => "text",
                }
            )));
        }
        let mut cells = Cells::new();
        for (label, term) in &formula.labelled {
            let term = self.term(term, None)?;
            cells.insert(
                label.clone(),
                serde_json::from_value(term).map_err(|error| refused("the term", error))?,
            );
        }
        let failed = |error| Error::Refused(format!("({name} …): {error}"));
        let asked = match name {
            crate::supplied::STORED => {
                let stored = SyntaxStoredQuery::new(cells).map_err(failed)?;
                Proposition::Resolver(Box::new(ResolverQuery::SyntaxStored(stored)))
            }
            crate::supplied::EXPAND => Proposition::Formula(FormulaQuery::SyntaxExpand(
                SyntaxExpandQuery::new(cells).map_err(failed)?,
            )),
            _ => Proposition::Formula(FormulaQuery::SyntaxRead(
                SyntaxReadQuery::new(cells).map_err(failed)?,
            )),
        };
        self.asked.push((name, DialogPremise::Assert(asked)));
        Ok(Json::Null)
    }

    /// A head, as the concept a Dialog-DB rule concludes. Its fields are
    /// that rule's variables, so each is tied to what the head says of
    /// it: a variable already going by the field's name needs nothing, a
    /// formula is lifted with the field as its value, and anything else
    /// is an equality.
    fn head(&mut self, read: &Read, fields: &[&Field]) -> Result<Json, Error> {
        if fields.is_empty() {
            return Err(Error::Refused(format!(
                "{} concludes no field",
                read.domain
            )));
        }
        let tie = |this: &str, is: Json| json!({ "assert": "==", "where": { "this": variable(this), "is": is } });
        match &read.entity {
            Term::Variable(name) if self.name(name) == "this" => {}
            Term::Blank => {
                return Err(Error::Refused(format!(
                    "{} is concluded of no entity",
                    read.domain
                )));
            }
            other => {
                let entity = self.term(other, None)?;
                self.when.push(tie("this", entity));
            }
        }
        let mut with = Map::new();
        // The records the premises take apart that a report's column has
        // already been tied to, so two columns of one pattern take two.
        let mut reported: Vec<usize> = Vec::new();
        for field in fields {
            if with
                .insert(field.label.clone(), attribute(field, Role::Attribute)?)
                .is_some()
            {
                return Err(Error::Refused(format!(
                    "{} names {} twice",
                    read.domain, field.label
                )));
            }
            // An entry's key is the head's key operand, `entry/key`. A
            // field of the same head named so would be the same operand.
            if let Some((key, _)) = &field.key {
                let operand = format!("{}/key", field.label);
                if fields.iter().any(|other| other.label == operand) {
                    return Err(Error::Refused(format!(
                        "{} has a field named {operand}, which is the key of its entry {}: \
                         the two would be one",
                        read.domain, field.label
                    )));
                }
                // A variable named after the operand is the operand: the
                // premises bind it, and nothing ties it.
                match key {
                    Term::Variable(name) if self.name(name) == operand => {}
                    key => {
                        let value = self.term(key, None)?;
                        self.when.push(tie(&operand, value));
                    }
                }
            }
            if let Some(Term::Variable(name)) = &field.layer {
                layer_operand(read)?;
                let operand = layered(field);
                if self.name(name) != operand {
                    let layer = self.term(&Term::Variable(name.clone()), None)?;
                    self.when.push(tie(&operand, layer));
                }
            }
            match &field.term {
                Term::Variable(name) if self.name(name) == field.label => {}
                Term::Blank => {
                    return Err(Error::Refused(format!(
                        "{} is concluded with no value",
                        field.attribute
                    )));
                }
                // A report's column of a struct its read takes apart is
                // the record the read holds, as a report of one read says
                // it ([`report`]): built again from the struct, the
                // entries it does not name (`{:v ?v}` reads any record
                // holding `:v`) and a blank in it are bound by nothing,
                // and Dialog-DB cannot build it.
                Term::Struct(form)
                    if read.domain.starts_with(REPORTED)
                        && let Some(at) = (0..self.shapes.len())
                            .find(|at| self.shapes[*at].1 == *form && !reported.contains(at)) =>
                {
                    reported.push(at);
                    let place = self.shapes[at].0.clone();
                    self.when.push(tie(&field.label, variable(&place)));
                }
                // A record the head concludes or writes is built of what
                // the premises bind: the field is that record. Dialog-DB
                // builds one in a rule that derives too (main's #957), so
                // a concept's record is one value.
                Term::Struct(form) if read.domain.starts_with(REPORTED) || has_variable(form) => {
                    let pattern = concluded(form, &mut |name| match name {
                        Some(name) => Variable::var(self.name(name)),
                        None => Variable::blank(),
                    })?;
                    self.built.push((field.label.clone(), pattern));
                }
                Term::Formula(formula) if !TYPES.contains(&formula.name.as_str()) => {
                    let lifted = self.formula(formula, Some(variable(&field.label)))?;
                    self.when.push(lifted);
                }
                other => {
                    let value = self.term(other, field.kind.as_deref())?;
                    self.when.push(tie(&field.label, value));
                }
            }
        }
        Ok(json!({ "with": with }))
    }

    /// Give the variables a head holds the names its fields have.
    fn adopt(&mut self, read: &Read, fields: &[&Field]) {
        if let Term::Variable(name) = &read.entity {
            self.names.insert(name.clone(), "this".into());
        }
        for field in fields {
            if let Term::Variable(name) = &field.term {
                self.names
                    .entry(name.clone())
                    .or_insert_with(|| field.label.clone());
            }
            // A key and a layer are operands of the head as its fields
            // are, `block/key` and `v/in`, and bound as they are: by the
            // variable written there, named after the operand.
            if let Some((Term::Variable(name), _)) = &field.key {
                self.names
                    .entry(name.clone())
                    .or_insert_with(|| format!("{}/key", field.label));
            }
            if let Some(Term::Variable(name)) = &field.layer {
                self.names
                    .entry(name.clone())
                    .or_insert_with(|| layered(field));
            }
        }
    }

    /// The patterns, put where their variables were written in a query
    /// Dialog-DB has read.
    fn place(&self, query: &mut ConceptQuery) {
        let placed: Vec<(String, Pattern)> = query
            .terms
            .iter()
            .filter_map(|(field, term)| {
                let (_, _, pattern) = self
                    .shapes
                    .iter()
                    .find(|(place, _, _)| term.name() == Some(place.as_str()))?;
                Some((field.clone(), pattern.clone()))
            })
            .collect();
        for (field, pattern) in placed {
            query.terms.set(field, pattern);
        }
    }

    /// What ties each pattern to the variable written in its place: an
    /// equality, which builds the value where the pattern's variables
    /// are bound and takes it apart where the variable is. A rule is
    /// handed to Dialog-DB written out, and a pattern has no written
    /// form, so these join its premises once the rest is read.
    fn equalities(&self) -> Vec<Proposition> {
        let built = self.built.iter().filter_map(|(field, pattern)| {
            match pattern.clone().is(Variable::<Any>::var(field.clone())) {
                DialogPremise::Assert(proposition) => Some(proposition),
                DialogPremise::Unless(_) => None,
            }
        });
        self.shapes
            .iter()
            .filter_map(|(place, _, pattern)| {
                match Pattern::from(Variable::<Any>::var(place.clone())).is(pattern.clone()) {
                    DialogPremise::Assert(proposition) => Some(proposition),
                    DialogPremise::Unless(_) => None,
                }
            })
            .chain(built)
            .collect()
    }

    fn rule(self, head: &str, concept: Json, description: Option<&str>) -> Json {
        let mut rule = Map::new();
        if let Some(description) = description {
            rule.insert("description".into(), json!(description));
        }
        rule.insert(head.into(), concept);
        rule.insert("when".into(), Json::Array(self.when));
        if !self.unless.is_empty() {
            rule.insert("unless".into(), Json::Array(self.unless));
        }
        Json::Object(rule)
    }
}

/// A retract as the design decides it.
///
/// - Through a concept by its entity alone, `(retract (todo todo:1))`,
///   it "retracts every field of the concept on that entity": a rule for
///   each field reads that field on the entity and retracts what it
///   read, so a field the entity holds nothing of leaves the others to
///   go. At the top level each read is a premise, run once.
/// - Of one entry of a collection with the entity, the key and the value
///   written, it retracts that entry, as a retract of one attribute's
///   value retracts just that value (the managing agent's reading).
///   One that leaves out the key or the value is not decided.
///
/// A retract that names some fields of a concept and not others is a
/// write that leaves fields out, refused as one. At the top level with
/// no premise, a retract by a variable entity is refused as any write
/// with no premise is: it needs its entity.
pub(crate) fn retracted(mut rule: Rule, form: &Syntax) -> Result<Vec<Rule>, Error> {
    let Head::Retract(read) = &rule.head else {
        return Ok(vec![rule]);
    };
    let bound = rule.bound();
    let unnamed = |term: &Term| match term {
        Term::Variable(name) => crate::syntax::unwritten(name) && !bound.contains(name),
        Term::Blank => true,
        _ => false,
    };
    if let Some(field) = read.fields.iter().find(|field| {
        field
            .key
            .as_ref()
            .is_some_and(|(key, _)| unnamed(key) || unnamed(&field.term))
    }) {
        return Err(Error::Unsupported(format!(
            "{form} retracts from {} and leaves out the key or the value of the entry: what \
             such a retract of a collection takes is not decided",
            field.attribute
        )));
    }
    let collection = read.fields.iter().any(|field| field.key.is_some());
    if !collection && !unnamed(&read.entity) && read.named(&bound).is_empty() {
        let read = read.clone();
        if rule.when.is_empty() && rule.unless.is_empty() {
            // With no premise its entity is written, as any write's is:
            // a variable there would retract every instance there is.
            if matches!(read.entity, Term::Variable(_)) {
                return Err(Error::Refused(format!(
                    "a write with no premise needs its entity: {}",
                    read.domain
                )));
            }
            rule.once = true;
        }
        // Each field is retracted by a rule of its own, reading that
        // field alone: a read of every field is a join, which matches
        // nothing once the entity holds nothing of one of them. Every
        // claim of the field is matched, and so retracted, not the one a
        // read under `:cardinality :one` elects: two claims of one field
        // are what two replicas make.
        return Ok(read
            .fields
            .iter()
            .map(|field| {
                let mut one = rule.clone();
                let only = Read {
                    fields: vec![field.clone()],
                    ..read.clone()
                };
                let mut every = only.clone();
                for field in &mut every.fields {
                    field.cardinality = Some("many".into());
                    field.pick = None;
                }
                one.head = Head::Retract(only);
                one.when.push(Premise::Read(every));
                one
            })
            .collect());
    }
    Ok(vec![rule])
}

/// A Dialog-DB rule concluding `read` when the premises of `rule` hold.
fn concluding(rule: &Rule, read: &Read, head: &str) -> Result<(Json, Vec<Proposition>), Error> {
    whole(read, &rule.bound())?;
    let fields: Vec<&Field> = read.fields.iter().collect();
    let mut scope = Scope::default();
    scope.adopt(read, &fields);
    scope.body(rule)?;
    let concept = scope.head(read, &fields)?;
    let patterns = scope.equalities();
    Ok((
        scope.rule(head, concept, rule.description.as_deref()),
        patterns,
    ))
}

/// A deductive rule as Dialog-DB reads it written out, with the
/// patterns it holds put among its premises.
fn deductive(
    written: Json,
    patterns: Vec<Proposition>,
    refusal: impl FnOnce(TypeError) -> Error,
) -> Result<DeductiveRule, Error> {
    let mut descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(written).map_err(|error| refused("the rule", error))?;
    descriptor.when.extend(patterns);
    let rule = descriptor
        .compile()
        .and_then(DeductiveRule::strict)
        .map_err(refusal)?;
    concluding_somewhere(rule)
}

/// `rule`, refused where its head names what can be no layer.
fn concluding_somewhere(rule: DeductiveRule) -> Result<DeductiveRule, Error> {
    if let Some(layer) = rule.misplaced() {
        let layer = layer.name().map_or("_".into(), |name| format!("?{name}"));
        return Err(Error::Refused(format!(
            "the rule concludes a fact in {layer}, which its premises never bind to a layer"
        )));
    }
    Ok(rule)
}

/// The cell of `premise`, one that must not hold where `negated`, that needs
/// a value and holds `_`, by Dialog-DB's name of it: what Dialog-DB refuses
/// any rule or query holding the premise for. `bound` names its variables.
pub(crate) fn blank_input(
    premise: &Premise,
    bound: BTreeSet<String>,
    negated: bool,
) -> Option<String> {
    let Premise::Formula(formula) = premise else {
        return None;
    };
    let mut scope = Scope {
        facts: true,
        bound,
        negated,
        ..Scope::default()
    };
    let compiled = scope.formula(formula, None).ok()?;
    scope.when.push(compiled);
    scope.when.into_iter().find_map(|written| {
        let proposition = serde_json::from_value::<Proposition>(written).ok()?;
        let premise = match negated {
            true => DialogPremise::Unless(Negation(proposition)),
            false => DialogPremise::Assert(proposition),
        };
        premise.blank_input().map(str::to_string)
    })
}

/// Dialog-DB's refusal of a rule, said in the author's terms: a binding
/// it finds missing is named by what the author wrote, and a variable
/// the notation made for a part of a pattern is left out. A field of
/// the head it finds unbound is named by the variable the author wrote
/// there, not by the rule's identity or the field's name alone.
fn rule_refused(error: TypeError, read: &Read) -> Error {
    match error {
        TypeError::UnboundVariable { variable, .. } => {
            let field = read.fields.iter().find(|field| {
                field.label == variable || field.attribute.ends_with(&format!("/{variable}"))
            });
            // The key of a line's cell, `block/key`, is named by what was
            // written for it, `?k` of `:key ?k`.
            let key = read.fields.iter().find_map(|field| match &field.key {
                Some((term, _)) if format!("{}/key", field.label) == variable => Some(term),
                _ => None,
            });
            let written = match key.or(field.map(|field| &field.term)) {
                Some(Term::Variable(name)) if !crate::syntax::unwritten(name) => format!("?{name}"),
                _ if variable.starts_with('?') => variable,
                _ => format!("what the head gives `{variable}:`"),
            };
            Error::Refused(format!(
                "{written} is bound by nothing the rule's premises say: a rule concludes what \
                 its premises bind"
            ))
        }
        TypeError::RequiredBindings { required } => {
            // A variable is named with its `?`, and a field of the
            // head by its field name.
            let mut named: Vec<String> = required
                .iter()
                .filter(|name| !crate::syntax::unwritten(name))
                .map(|name| match name.starts_with('?') {
                    true => name.to_string(),
                    false => format!("{name}:"),
                })
                .collect();
            named.sort();
            Error::Refused(format!(
                "Dialog-DB refuses the rule: its premises do not bind what its head \
                 concludes under {}; a rule that derives concludes values its premises \
                 bind, and a pattern in its head is not built from them",
                named.join(", ")
            ))
        }
        // A key the body binds to a value of no text type: the key's
        // operand, `block/key`, is named by what was written for it.
        TypeError::HeadField {
            field,
            variable,
            inferred,
            ..
        } if field.ends_with("/key") => {
            let inferred = inferred
                .primitive_part()
                .iter()
                .map(type_word)
                .collect::<Vec<_>>()
                .join(" or ");
            // A head of facts names the operand by the entry's value, `?r/key`.
            let holds = |cell: &Field| match &cell.term {
                Term::Variable(name) => format!("?{}/key", name.trim_start_matches('?')) == field,
                _ => false,
            };
            let written = read.fields.iter().find_map(|cell| match &cell.key {
                Some((term, _)) if format!("{}/key", cell.label) == field || holds(cell) => {
                    Some(term)
                }
                _ => None,
            });
            let written = match written {
                Some(Term::Variable(name)) if !crate::syntax::unwritten(name) => format!("?{name}"),
                None if variable != field && !crate::syntax::unwritten(&variable) => {
                    format!("?{variable}")
                }
                _ => "the key".to_string(),
            };
            Error::Refused(format!(
                "{written} is the key: of {}, and its premises bind it to {inferred}; a key is a \
                 name, text, `\"N1\"`, so the rule would conclude nothing: bind the key from text",
                read.written.as_deref().unwrap_or(&read.domain)
            ))
        }
        // A head variable only an optional premise binds, `(option ?r)`:
        // named as written, not by the rule's identity.
        TypeError::RequiredHeadFromOptional { variable, .. } => {
            let name = variable.trim_start_matches('?');
            let (written, instead) = match crate::syntax::unwritten(name) {
                true => (
                    "a value its head concludes".to_string(),
                    "a variable".to_string(),
                ),
                false => (format!("?{name}"), format!("`?{name}`")),
            };
            Error::Refused(format!(
                "the rule's head says {written}, which only an optional premise binds, by an \
                 `(option …)`: where the value is absent the rule would conclude nothing; write \
                 {instead} in place of that `(option …)`, to read only what holds a value"
            ))
        }
        TypeError::Unsettled(shared) => {
            // One the author ties to another by an equality is either.
            let named = |name: &&String| !crate::syntax::unwritten(name.trim_start_matches('?'));
            let name = shared.names.iter().find(named);
            let name = name.map_or("_", |name| name.trim_start_matches('?'));
            Error::SharedOptional(format!(":in ?{name}"), shared.first, shared.second)
        }
        // Which premise it is as written, [`crate::check`] finds.
        TypeError::NegatedPattern { premise } => {
            Error::NegatedPattern(premise, crate::phase::negated::IN_TWO.into())
        }
        // A variable after `...` that the engine finds to hold no collection.
        TypeError::TypeInference { reason } => {
            let heads = read.fields.iter().filter_map(|field| match &field.term {
                Term::Struct(head) => Some(head),
                _ => None,
            });
            let mut taken = heads.flat_map(crate::view::shape::spread::taken);
            let scattered = taken.find(|name| reason.contains(&format!("variable ?{name} ")));
            match scattered {
                Some(name) => crate::view::shape::ShapeError::Scattered(name.into()).into(),
                None => refused("the rule", TypeError::TypeInference { reason }),
            }
        }
        error => refused("the rule", error),
    }
}

/// The word a document writes a value's type by, `(:integer ?x)`.
fn type_word(kind: dialog_query::corpus::Type) -> String {
    // The word is the type's entity without its colon: `text:` is
    // `text`, `natural:8` is `natural8`.
    let word = kind.uri().replace(':', "");
    match TYPES.contains(&word.as_str()) {
        true => word,
        false => kind.uri().to_string(),
    }
}

fn deduce(rule: &Rule, read: &Read) -> Result<Step, Error> {
    // Dialog-DB has the fold and refuses it here (`ReduceInOpenRule`):
    // a rule that derives is read by rules installed after it, and a
    // fold has no reading over a relation still being derived.
    if let Some(field) = read
        .fields
        .iter()
        .find(|field| matches!(field.term, Term::Fold { .. }))
    {
        return Err(Error::Unsupported(format!(
            "{} is a fold in a rule that derives: Dialog-DB admits a fold where nothing is still being derived, in a query, a subscription or a rule that writes, and refuses one in a rule that derives",
            field.attribute
        )));
    }
    let (written, patterns) = concluding(rule, read, "deduce")?;
    deductive(written, patterns, |error| rule_refused(error, read))
        .map(|rule| Step::Deduce(Box::new(rule.into())))
}

fn induce(rule: &Rule, read: &Read, head: &str) -> Result<InductiveRule, Error> {
    let (written, patterns) = concluding(rule, read, head)?;
    let mut descriptor: InductiveRuleDescriptor =
        serde_json::from_value(written).map_err(|error| refused("the rule", error))?;
    descriptor.when.extend(patterns);
    descriptor
        .compile()
        .and_then(InductiveRule::strict)
        .map_err(|error| rule_refused(error, read))
}

/// What a [`report`] is made for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum For {
    /// To be answered, by the rule that derives it where it has one.
    Answers,
    /// For its premises alone ([`premised`]).
    Premises,
}

/// A report. When the premises are one read, the read is what is
/// selected, and a row is the head filled from the match. Otherwise a
/// rule derives a relation of the report's own, a column for each
/// variable the head holds, and that relation is what is selected.
///
/// `to` says whether the rule is made.
fn report(rule: &Rule, read: &Read, site: &str, to: For) -> Result<Step, Error> {
    // A query's row of a part read through several definitions names
    // the part: each definition is a rule of its own, and every one of
    // them derives the one relation the part is named by, so one select
    // reads them all.
    let mut read = read.clone();
    let mut site = site.to_string();
    let mut parted = false;
    if read.domain == crate::select::ROW
        && let Some(at) = read
            .fields
            .iter()
            .position(|field| field.label == crate::select::PART)
        && let Term::Text(part) = &read.fields[at].term
    {
        site = part.clone();
        read.fields.remove(at);
        parted = true;
    }
    let site = site.as_str();
    let read = &read;
    let bound = rule.bound();
    // A read of a command names no entity, so where it is reported each
    // side of the query has an entity of its expansion's own. The row
    // says the entity the premise of the same relation read.
    let mut read = read.clone();
    if let Term::Variable(name) = &read.entity
        && crate::syntax::unwritten(name)
        && !bound.contains(name)
        && let Some(entity) = rule.when.iter().find_map(|premise| match premise {
            Premise::Read(premise) if premise.domain == read.domain => Some(premise.entity.clone()),
            _ => None,
        })
    {
        read.entity = entity;
    }
    let read = &read;
    let fields = read.named(&bound);
    let keys = fields
        .iter()
        .filter_map(|field| field.key.as_ref().map(|(key, _)| key));
    for term in fields
        .iter()
        .map(|field| &field.term)
        .chain(keys)
        .chain([&read.entity])
    {
        if let Term::Variable(name) = term
            && !bound.contains(name)
        {
            return Err(Error::Refused(format!(
                "the report holds ?{name}, which no premise binds"
            )));
        }
    }
    // A term that is a constant, as the form it is; `None` for any other.
    let shown = |term: &Term| -> Result<Option<Syntax>, Error> {
        Ok(match term {
            Term::Text(text) => Some(Syntax::Constant(Value::String(text.clone()))),
            Term::Number(text) => Some(Syntax::Constant(syntax::number(text)?)),
            Term::Entity(uri) => Some(Syntax::Constant(syntax::entity(uri)?)),
            Term::Symbol(name) if name == "true" || name == "false" => {
                Some(Syntax::Constant(Value::Boolean(name == "true")))
            }
            Term::Symbol(name) => Some(Syntax::Reference(name.clone())),
            Term::Variable(_)
            | Term::Blank
            | Term::Formula(_)
            | Term::Struct(_)
            | Term::Fold { .. } => None,
        })
    };

    // A query's row that is one record too is derived by a rule, so the
    // record is a value the select binds, which a fold can collect.
    let recorded = parted
        || read.domain == crate::select::ROW
            && fields
                .iter()
                .any(|field| matches!(field.term, Term::Struct(_)));
    // A read of one field that may be missing, or that asks whether it
    // was deduced, is an attribute read (`Scope::optional`,
    // `Scope::fact`), which no concept select is: it is reported by the
    // relation derived below.
    let attribute_read = |read: &Read| matches!(read.fields.as_slice(), [field] if field.optional || field.deduced.is_some());
    if let ([Premise::Read(only)], []) = (rule.when.as_slice(), rule.unless.as_slice())
        && !recorded
        && !attribute_read(only)
    {
        let mut scope = Scope::default();
        let select = scope.read(only)?;
        if scope.when.is_empty() {
            let slot = |term: &Term, scope: &mut Scope| match (term, shown(term)?) {
                (_, Some(form)) => Ok(Slot::Is(form)),
                (Term::Variable(name), _) => Ok(Slot::Bound(scope.name(name))),
                (Term::Struct(form), _) => {
                    // The struct as the read holds it, where the head
                    // says the one the read takes apart.
                    let read = scope
                        .shapes
                        .iter()
                        .find(|(_, written, _)| written == form)
                        .map(|(_, _, pattern)| pattern.clone());
                    match read {
                        // A direct select says an answer as the value
                        // the pattern builds, and one that holds a
                        // pattern for each item that names no variable
                        // builds none: the relation derived below says
                        // the value as it was read.
                        Some(pattern) if pattern.has_blank() => Err(Error::Unsupported(
                            "a report of a pattern no row builds from one read".into(),
                        )),
                        Some(pattern) => Ok(Slot::Built(pattern)),
                        None => Ok(Slot::Built(concluded(form, &mut |name| match name {
                            Some(name) => Variable::var(scope.name(name)),
                            None => Variable::blank(),
                        })?)),
                    }
                }
                _ => Err(Error::Unsupported(
                    "a report of a computed value from one read".into(),
                )),
            };
            let direct = (|| {
                let entity = slot(&read.entity, &mut scope)?;
                let fields = fields
                    .iter()
                    .map(|field| {
                        let key = match &field.key {
                            Some((key, _)) => Some(slot(key, &mut scope)?),
                            None => None,
                        };
                        Ok((field.label.clone(), key, slot(&field.term, &mut scope)?))
                    })
                    .collect::<Result<Vec<_>, Error>>()?;
                Ok::<_, Error>((entity, fields))
            })();
            // An error here says a term is no slot of a direct select (a
            // value computed for the report); the relation derived below
            // reports it, and refuses what it cannot.
            if let Ok((entity, fields)) = direct {
                let mut select: ConceptQuery =
                    serde_json::from_value(select).map_err(|error| refused("the query", error))?;
                scope.place(&mut select);
                let premises = vec![DialogPremise::Assert(Proposition::Concept(select.clone()))];
                return Ok(Step::Query(Box::new(Query {
                    rule: None,
                    laid: Vec::new(),
                    select,
                    domain: read.written.clone().unwrap_or_else(|| read.domain.clone()),
                    entity,
                    fields,
                    derives: None,
                    asked: None,
                    names: BTreeMap::new(),
                    premises,
                    variables: scope.names,
                    said: Vec::new(),
                    answer: None,
                    several: Vec::new(),
                    known: Vec::new(),
                })));
            }
        }
    }

    // Twelve characters of the site's reference: a name is short, and
    // 58 to the twelfth sites leave two of them alike only by chance.
    let length = site_length();
    let relation = format!(
        "{REPORTED}{}",
        site.chars().take(length).collect::<String>()
    );
    let derives = Some((relation.clone(), site.to_string()));
    let mut scope = Scope {
        asks: true,
        ..Scope::default()
    };
    let entity = match (&read.entity, shown(&read.entity)?) {
        (Term::Variable(name), _) => {
            scope.names.insert(name.clone(), "this".into());
            Slot::Bound("this".into())
        }
        (_, Some(form)) => Slot::Is(form),
        _ => {
            return Err(Error::Refused(format!(
                "a fact is of something, and this one of {} says of nothing what it is of: write \
                 who or what it is, or a variable, before the relation, `(?it :name/of …)`",
                read.domain
            )));
        }
    };
    // A column for each field that holds a variable or a computation.
    let mut columns: Vec<Field> = Vec::new();
    let mut slots = Vec::new();
    for field in &fields {
        // An entry's key is a column of its own.
        let key = match &field.key {
            None => None,
            Some((key, _)) => Some(match shown(key)? {
                Some(form) => Slot::Is(form),
                None => {
                    let column = format!("c{}", columns.len());
                    if let Term::Variable(name) = key {
                        scope
                            .names
                            .entry(name.clone())
                            .or_insert_with(|| column.clone());
                    }
                    columns.push(Field {
                        label: column.clone(),
                        attribute: format!("{relation}/{column}"),
                        term: key.clone(),
                        kind: None,
                        pick: None,
                        cardinality: None,
                        listed: Vec::new(),
                        only: None,
                        deduced: None,
                        layer: None,
                        key: None,
                        optional: false,
                    });
                    Slot::Bound(column)
                }
            }),
        };
        let slot = match shown(&field.term)? {
            Some(form) => Slot::Is(form),
            None => {
                let column = format!("c{}", columns.len());
                if let Term::Variable(name) = &field.term {
                    scope
                        .names
                        .entry(name.clone())
                        .or_insert_with(|| column.clone());
                }
                columns.push(Field {
                    label: column.clone(),
                    attribute: format!("{relation}/{column}"),
                    term: field.term.clone(),
                    kind: None,
                    pick: None,
                    cardinality: None,
                    listed: Vec::new(),
                    only: None,
                    deduced: None,
                    layer: None,
                    key: None,
                    // A column only a field that may be missing binds is
                    // one in the head, so a row with it absent is
                    // concluded and read, the column absent.
                    optional: field.optional,
                });
                Slot::Bound(column)
            }
        };
        // A field that is the entity reads as the entity, so the select
        // binds one variable to both.
        let slot = match (&field.term, &read.entity) {
            (Term::Variable(term), Term::Variable(entity)) if term == entity => {
                Slot::Bound("this".into())
            }
            _ => slot,
        };
        slots.push((field.label.clone(), key, slot));
    }
    // Two columns beside the entity are two fields of it, and two rows
    // of one entity would be read back crossed, a field of one beside a
    // field of the other. The row is concluded as one record too, which
    // is one value, and read back from it. A query's row is one already.
    let recorded = columns.len() > 1 && read.domain != crate::select::ROW;
    // A head holds one value that is always there. A row with none, every
    // part of the fact reported a constant or read where it may be
    // missing, says that it holds: the row of an entity without the value
    // is a row.
    if !recorded && columns.iter().all(|column| column.optional) {
        columns.push(Field {
            label: "holds".into(),
            attribute: format!("{relation}/holds"),
            term: Term::Symbol("true".into()),
            kind: None,
            pick: None,
            cardinality: None,
            listed: Vec::new(),
            only: None,
            deduced: None,
            layer: None,
            key: None,
            optional: false,
        });
    }
    // A query asking a formula whose code is the notation's reads its
    // rows from the variables of its premises, so nothing of it is
    // recorded.
    let plain = slots.clone();
    if recorded {
        // Each column's variable, under a name no author can write.
        for column in &columns {
            scope.names.insert(
                crate::syntax::tagged("", &column.label),
                column.label.clone(),
            );
        }
        let record = Syntax::Map(
            columns
                .iter()
                .map(|column| {
                    (
                        Syntax::Reference(column.label.clone()),
                        Syntax::Variable(crate::syntax::tagged("", &column.label)),
                    )
                })
                .collect(),
        );
        columns.push(Field {
            label: RECORD.into(),
            attribute: format!("{relation}/{RECORD}"),
            term: Term::Struct(record),
            kind: None,
            pick: None,
            cardinality: None,
            listed: Vec::new(),
            only: None,
            deduced: None,
            layer: None,
            key: None,
            optional: false,
        });
        let read_back = |slot: Slot| match slot {
            Slot::Bound(name) if name != "this" => Slot::Field(RECORD.into(), name),
            other => other,
        };
        slots = slots
            .into_iter()
            .map(|(label, key, slot)| (label, key.map(read_back), read_back(slot)))
            .collect();
    }
    scope.body(rule)?;
    let head = Read {
        domain: relation,
        written: None,
        entity: read.entity.clone(),
        fields: columns,
    };
    let concept = scope.head(&head, &head.fields.iter().collect::<Vec<_>>())?;
    let patterns = scope.equalities();
    let mut terms = Map::new();
    terms.insert("this".into(), variable("this"));
    for column in &head.fields {
        if !recorded || column.label == RECORD {
            terms.insert(column.label.clone(), variable(&column.label));
        }
    }
    // A recorded row is read back from its record alone: a select of the
    // columns beside it would match each column of the entity's every
    // row, and give one answer once for each way they cross.
    let mut selected = concept.clone();
    if recorded && let Some(Json::Object(with)) = selected.get_mut("with") {
        with.retain(|label, _| label == RECORD);
    }
    let select = json!({ "assert": selected, "where": terms });
    let select: ConceptQuery =
        serde_json::from_value(select).map_err(|error| refused("the query", error))?;
    let variables = scope.names.clone();
    if !scope.asked.is_empty() {
        let asked = asked(scope, concept, patterns, read, &entity, &plain)?;
        return Ok(Step::Query(Box::new(Query {
            rule: None,
            laid: Vec::new(),
            select,
            domain: read.written.clone().unwrap_or_else(|| read.domain.clone()),
            entity,
            fields: plain,
            derives: None,
            premises: asked.premises.clone(),
            asked: Some(asked),
            names: BTreeMap::new(),
            variables,
            said: Vec::new(),
            answer: None,
            several: Vec::new(),
            known: Vec::new(),
        })));
    }
    let written = scope.rule("deduce", concept, None);
    let premises = premises(written.clone(), patterns.clone(), Vec::new())?;
    let derived = match to {
        For::Premises => None,
        For::Answers => Some(deductive(written, patterns, |error| {
            unlisted_subject(&error, rule, read)
                .unwrap_or_else(|| as_written(rule_refused(error, read), &variables))
        })?),
    };
    Ok(Step::Query(Box::new(Query {
        rule: derived,
        laid: Vec::new(),
        select,
        domain: read.written.clone().unwrap_or_else(|| read.domain.clone()),
        entity,
        fields: slots,
        derives,
        asked: None,
        names: BTreeMap::new(),
        premises,
        variables,
        said: Vec::new(),
        answer: None,
        several: Vec::new(),
        known: Vec::new(),
    })))
}

/// `error`, a refusal of a select's rule, naming each variable as the
/// author wrote it. A variable the select reports is a column of its
/// report to Dialog-DB, `c0`, whose refusal says that name: `names` holds
/// the name each variable went by. What the refusal quotes is left as it
/// is, and so is `?c0`, which is how a variable is written: an author may
/// call one of theirs so.
fn as_written(error: Error, names: &BTreeMap<String, String>) -> Error {
    let Error::Refused(text) = error else {
        return error;
    };
    let columns: BTreeMap<&str, &str> = names
        .iter()
        .filter(|(name, column)| {
            !crate::syntax::unwritten(name)
                && column.strip_prefix('c').is_some_and(|at| {
                    !at.is_empty() && at.bytes().all(|byte| byte.is_ascii_digit())
                })
        })
        .map(|(name, column)| (column.as_str(), name.as_str()))
        .collect();
    let part_of_a_name = |char: char| char.is_alphanumeric() || "?_-/:.[]".contains(char);
    let mut said = String::with_capacity(text.len());
    let mut quoted = false;
    let mut rest = text.as_str();
    while let Some(first) = rest.chars().next() {
        let length = match part_of_a_name(first) {
            // What a text escapes, `\"`, does not end it.
            _ if quoted && first == '\\' => rest
                .char_indices()
                .nth(2)
                .map_or(rest.len(), |(after, _)| after),
            true => rest
                .find(|char| !part_of_a_name(char))
                .unwrap_or(rest.len()),
            false => first.len_utf8(),
        };
        let (word, after) = rest.split_at(length);
        quoted ^= first == '"';
        // A name at the end of a clause is followed by its colon or point.
        let name = word.trim_end_matches([':', '.']);
        match columns.get(name) {
            Some(written) if !quoted => {
                said.push('?');
                said.push_str(written);
                said.push_str(&word[name.len()..]);
            }
            _ => said.push_str(word),
        }
        rest = after;
    }
    Error::Refused(said)
}

/// What to say of `error`, the refusal of the rule of a select of `rule`'s
/// premises that reports `read`, where what it finds unbound is a subject:
/// one whose every fact read may be missing, so that nothing says which
/// subjects there are. `None` for any other refusal.
fn unlisted_subject(error: &TypeError, rule: &Rule, read: &Read) -> Option<Error> {
    let TypeError::RequiredBindings { required } = error else {
        return None;
    };
    // The subjects of the reads that may be missing, by name.
    let subjects: BTreeSet<&str> = rule
        .when
        .iter()
        .filter_map(|premise| match premise {
            Premise::Read(read)
                if !read.fields.is_empty() && read.fields.iter().all(|field| field.optional) =>
            {
                match &read.entity {
                    Term::Variable(name) => Some(name.as_str()),
                    _ => None,
                }
            }
            _ => None,
        })
        .collect();
    let mut unlisted = BTreeSet::new();
    for name in required.iter() {
        // The subject the select reports is `this` in its rule.
        let name = match (&read.entity, name.trim_start_matches('?')) {
            (Term::Variable(subject), "this") => subject.as_str(),
            (_, name) => name,
        };
        match subjects.get(name) {
            Some(subject) => unlisted.insert(*subject),
            // A variable of the notation's own is no word of the author's.
            None if syntax::unwritten(name) => continue,
            None => return None,
        };
    }
    let written: Vec<String> = unlisted
        .into_iter()
        .filter(|name| !syntax::unwritten(name))
        .map(|name| format!("?{name}"))
        .collect();
    if written.is_empty() {
        return None;
    }
    let subject = written.join(" and ");
    Some(Error::Refused(format!(
        "nothing says which {subject} to list: every fact this question reads of it may be \
         missing, `(option ?v)`; read one without `option`, or name the subject"
    )))
}

/// The premises of the rule `written` asked with no rule: its `when`,
/// then `patterns`, which tie each pattern to the variable in its place,
/// then `asked`, the formulas whose code is the notation's, then its
/// `unless` as negations.
fn premises(
    written: Json,
    patterns: Vec<Proposition>,
    asked: Vec<DialogPremise>,
) -> Result<Vec<DialogPremise>, Error> {
    let descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(written).map_err(|error| refused("the query", error))?;
    let mut premises: Vec<DialogPremise> = descriptor
        .when
        .into_iter()
        .chain(patterns)
        .map(DialogPremise::Assert)
        .collect();
    premises.extend(asked);
    premises.extend(
        descriptor
            .unless
            .into_iter()
            .map(|proposition| DialogPremise::Unless(Negation(proposition))),
    );
    Ok(premises)
}

/// The query of a report whose premises ask a formula whose code is the
/// notation's: the premises the rule would hold, asked with no rule, a
/// row each column's variable, and the entity where the report's is a
/// variable. A pattern or a record the head builds is bound among the
/// premises (`patterns`), as the rule binds it.
fn asked(
    mut scope: Scope,
    concept: Json,
    patterns: Vec<Proposition>,
    read: &Read,
    entity: &Slot,
    slots: &[(String, Option<Slot>, Slot)],
) -> Result<Asked, Error> {
    let (names, asked): (Vec<&'static str>, Vec<DialogPremise>) =
        std::mem::take(&mut scope.asked).into_iter().unzip();
    let premises = premises(scope.rule("deduce", concept, None), patterns, asked)?;
    let mut selected: Vec<String> = Vec::new();
    for (_, key, slot) in slots {
        for slot in key.iter().chain([slot]) {
            if let Slot::Bound(name) = slot
                && name != "this"
                && !selected.contains(name)
            {
                selected.push(name.clone());
            }
        }
    }
    let failed = |error| Error::Refused(format!("{}: {error}", read.domain));
    let mut query = PremiseQuery::new(premises.clone(), selected).map_err(failed)?;
    // A row carries an entity where the report's is a variable; a
    // constant one is the report's own.
    if matches!(entity, Slot::Bound(name) if name == "this") {
        query = query.this("this").map_err(failed)?;
    }
    Ok(Asked {
        query,
        formula: names[0],
        premises,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No warning quotes a name the notation gave a relation of its own:
    /// one left in it, quoted or bare, is said as what it is; a name that
    /// only shares the letters, `dialog.name`, an attribute written in
    /// the document, `xyz.t/name`, and the engine's own `dialog.rule/…`
    /// stay as written.
    #[cfg(feature = "repository")]
    #[test]
    fn it_says_no_name_the_notation_gave_a_relation_of_its_own() {
        for (text, said) in [
            (
                "reserved: the rule concludes dialog.n.report.qabc123/c0, which Dialog-DB keeps",
                "reserved: the rule concludes a relation the notation keeps for itself, which \
                 Dialog-DB keeps",
            ),
            (
                "needs: the rule reads `dialog.n.f.abc/count`, which only a rule derives",
                "needs: the rule reads a relation the notation keeps for itself, which only a \
                 rule derives",
            ),
            ("in dialog.n", "in a relation the notation keeps for itself"),
            (
                "dialog.name and xyz.t/name and dialog.rule/invalid",
                "dialog.name and xyz.t/name and dialog.rule/invalid",
            ),
        ] {
            assert_eq!(unnamed(text), said, "{text}");
        }
    }
    use crate::parse;

    /// What `text` compiles to, a primitive rule written as text: a
    /// variable written `?x.1` is one an expansion made, `x[1]`, which no
    /// text can spell.
    fn steps(text: &str) -> Result<Vec<Step>, Error> {
        compile(&made_up(&parse(text)?.remove(0)))
    }

    /// `tree` with each variable written with a `.` named as one an
    /// expansion made.
    fn made_up(tree: &Syntax) -> Syntax {
        match tree {
            Syntax::Variable(name) => match name.split_once('.') {
                Some((name, site)) => Syntax::Variable(crate::syntax::tagged(name, site)),
                None => tree.clone(),
            },
            Syntax::Application(operator, operand) => Syntax::Application(
                Box::new(made_up(operator)),
                Parameters {
                    items: operand.items.iter().map(made_up).collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| (label.clone(), made_up(term)))
                        .collect(),
                },
            ),
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (made_up(key), made_up(value)))
                    .collect(),
            ),
            Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(made_up).collect()),
            other => other.clone(),
        }
    }

    /// A compiled rule as Dialog-DB reads it, written out.
    fn written(step: &Step) -> Json {
        match step {
            Step::Deduce(rule) => serde_json::to_value(&rule.rule).unwrap(),
            Step::Induce(rule) => serde_json::to_value(&rule.rule).unwrap(),
            other => panic!("not a rule: {other:?}"),
        }
    }

    /// Whether `rule` ties `operand` to a value with an equality among
    /// its premises.
    fn ties(rule: &Json, operand: &str) -> bool {
        rule.to_string().contains(r#""assert":"==","where":{"is":"#)
            && rule
                .to_string()
                .contains(&format!(r#""this":{{"?":{{"name":"{operand}"}}}}"#))
    }

    /// A head's key and layer operands, `block/key` and `v/in`, are bound
    /// as its fields are: the variable written in their place is named
    /// after the operand, so the rule holds no equality to tie them, and
    /// two rules that differ only in the name written there are one rule,
    /// written out alike and of one identity. A deriving head and a
    /// writing one alike.
    #[test]
    fn it_binds_a_heads_key_and_layer_as_it_binds_its_fields() {
        for (head, read) in [
            (
                "(xyz.nb {:of ?n :block (:entry {:of ?b :key ?KEY :by :position})})",
                "(xyz.src {:of ?n :block ?b :at ?KEY})",
            ),
            (
                "(assert (xyz.nb {:of ?n :block (:entry {:of ?b :key ?KEY :by :position})}))",
                "(xyz.src {:of ?n :block ?b :at ?KEY})",
            ),
            (
                "(assert (xyz.seen {:of ?n :v (:in {:of ?b :at ?KEY})}))",
                "(xyz.src {:of ?n :v (:in {:of ?b :at ?KEY})})",
            ),
        ] {
            let operand = if head.contains(":entry") {
                "block/key"
            } else {
                "v/in"
            };
            let compiled = |name: &str| {
                let text = format!("(rule {head} {read})").replace("KEY", name);
                let steps = steps(&text).unwrap();
                let [step] = steps.as_slice() else {
                    panic!("one rule: {text}");
                };
                written(step)
            };
            let k = compiled("k");
            assert!(!ties(&k, operand), "{head}: {k}");
            assert!(
                k.to_string()
                    .contains(&format!(r#"{{"?":{{"name":"{operand}"}}}}"#)),
                "{head}: the premise binds {operand} itself: {k}"
            );
            assert_eq!(k, compiled("position"), "{head}");
        }
        // A key or a layer nothing binds is refused still, named.
        for text in [
            "(rule (xyz.nb {:of ?n :block (:entry {:of ?b :key ?k :by :position})}) (xyz.src {:of ?n :block ?b}))",
            "(rule (assert (xyz.seen {:of ?n :v (:in {:of ?b :at ?k})})) (xyz.src {:of ?n :v ?b}))",
        ] {
            let refused = steps(text);
            assert!(
                matches!(&refused, Err(Error::Refused(why)) if why.contains("?k")),
                "{text}: {refused:?}"
            );
        }
    }

    #[test]
    fn it_compiles_a_write_with_no_premise_to_a_statement() {
        let steps = steps(
            r#"(rule (assert (xyz.todo {:of todo:1 :text (:last (:text "Buy milk")) :n 3})))"#,
        )
        .unwrap();
        let [Step::Assert(statement)] = steps.as_slice() else {
            panic!("one assertion");
        };
        assert_eq!(statement.this.to_string(), "todo:1");
        // A tree keeps no order of field names, so the fields come by name.
        assert_eq!(statement.with[0].is, Value::UnsignedInt(3));
        assert_eq!(
            statement.with[0].cardinality,
            dialog_query::Cardinality::Many
        );
        assert_eq!(statement.with[1].is, Value::String("Buy milk".into()));
        assert_eq!(
            statement.with[1].cardinality,
            dialog_query::Cardinality::One
        );
    }

    #[test]
    fn it_compiles_a_head_to_a_rule_of_its_kind() {
        let premise = "(xyz.counter {:of ?c :count (:last (:natural ?n))})";
        let asserted = steps(&format!(
            "(rule (assert (xyz.counter {{:of ?c :count (:last (:natural ?next))}})) {premise} (:math-sum {{:of ?n :with 1 :is ?next}}))"
        ))
        .unwrap();
        assert!(matches!(asserted.as_slice(), [Step::Induce(_)]));
        let retracted = steps(&format!(
            "(rule (retract (xyz.counter {{:of ?c :stale ?n}})) {premise})"
        ))
        .unwrap();
        assert!(matches!(retracted.as_slice(), [Step::Induce(_)]));
        let derived = steps(&format!("(rule (xyz.seen {{:of ?c :count ?n}}) {premise})")).unwrap();
        assert!(matches!(derived.as_slice(), [Step::Deduce(_)]));
    }

    #[test]
    fn it_says_what_dialog_has_no_counterpart_for() {
        assert!(matches!(
            steps(
                "(rule (report (xyz.a {:of ?a :n ?n})) (xyz.a {:of ?a :n ?n}) (:like {:of ?n :with \"x\"}))"
            ),
            Err(Error::Unsupported(_))
        ));
    }

    /// An assert of claims on the channel issues a command: an `induce`
    /// whose entity is derived by `entity-from`.
    #[test]
    fn it_compiles_a_command_a_rule_issues_to_a_rule_over_a_transient_concept() {
        let steps = steps(
            "(induce {:when #{(_ claim-one {:the :xyz.counter/count :of ?d :is ?n})
                             ({:relation :xyz.go/counter :payload {:counter ?d}} entity-from ?c)}
                      :assert #{(:channel claim-one {:the :xyz.go/counter :of ?c :is {:counter ?d}})}})",
        )
        .unwrap();
        assert!(matches!(steps.as_slice(), [Step::Induce(_)]), "{steps:?}");

        // At the top level, a dispatched statement under the entity
        // its content derives, the same whatever the order it is said in.
        let issued = |text: &str| match compile(&parse(text).unwrap().remove(0)).unwrap().as_slice()
        {
            [Step::Issue(statement)] => statement.this.clone(),
            other => panic!("one command issued: {other:?}"),
        };
        let one = issued(
            r#"(induce {:when #{({:relation :xyz.go/cmd :payload {:a 1 :b "x"}} entity-from ?c)}
                        :assert #{(:channel claim-one {:the :xyz.go/cmd :of ?c :is {:a 1 :b "x"}})}})"#,
        );
        assert!(one.as_str().starts_with("id:"));
        assert_eq!(
            one,
            issued(
                r#"(induce {:when #{({:relation :xyz.go/cmd :payload {:b "x" :a 1}} entity-from ?d)}
                            :assert #{(:channel claim-one {:the :xyz.go/cmd :of ?d :is {:b "x" :a 1}})}})"#,
            )
        );
        assert_ne!(
            one,
            issued(
                r#"(induce {:when #{({:relation :xyz.go/cmd :payload {:a 2 :b "x"}} entity-from ?c)}
                            :assert #{(:channel claim-one {:the :xyz.go/cmd :of ?c :is {:a 2 :b "x"}})}})"#,
            )
        );
    }

    /// A fold is read, and nothing runs it yet. In a head that derives
    /// it is what Dialog-DB has and refuses there, which is said as
    /// unsupported. Anywhere else it is no term.
    #[test]
    fn it_says_a_fold_in_a_head_that_derives_is_not_supported() {
        // A derived attribute the notation named: it is shown as written.
        let domain = crate::syntax::derived_read("list", "count-open");
        assert!(matches!(
            steps(&format!(
                "(rule ({domain} {{:of ?l :is (count ?t)}})
                   (xyz.todo {{:of ?t :list ?l}}))"
            )),
            Err(Error::Unsupported(said)) if said.contains("list/count-open is a fold")
        ));
        // One it did not name is no derived attribute of the notation's.
        assert!(matches!(
            steps(
                "(rule (dialog.n.c.listcountopen {:of ?l :is (count ?t)})
                   (xyz.todo {:of ?t :list ?l}))"
            ),
            Err(Error::Reserved(name)) if name == "dialog.n.c.listcountopen"
        ));
        for written in [
            "(rule (assert (xyz.list {:of ?l :open (count ?t)})) (xyz.todo {:of ?t :list ?l}))",
            "(rule (xyz.busy {:of ?l :n ?n}) (xyz.todo {:of ?t :list ?l}) (xyz.cap {:of ?l :n (count ?t)}))",
        ] {
            assert!(
                matches!(
                    steps(written),
                    Err(Error::Refused(said)) if said.contains("gathers in what a rule or a query concludes, and after `=`")
                ),
                "{written}"
            );
        }
    }

    /// A retract of a collection that leaves out its entry's key or its
    /// value is not decided. One that writes the entity, the key and the
    /// value compiles, at the top level and in a rule.
    #[test]
    fn it_refuses_a_retract_from_a_collection_that_leaves_out_its_key_or_value() {
        for text in [
            "(rule (retract (xyz.n {:of ?b :entry (:entry {:of ?x.1 :key ?p :by :position})})) (xyz.c {:of ?b :at ?p}))",
            "(rule (retract (xyz.n {:of ?b :entry (:entry {:of ?x :key ?p.1 :by :position})})) (xyz.c {:of ?b :on ?x}))",
        ] {
            assert!(
                matches!(steps(text), Err(Error::Unsupported(why)) if why.contains("leaves out the key or the value")),
                "{text}"
            );
        }
        assert!(matches!(
            steps(r#"(rule (retract (xyz.n {:of notebook:1 :entry (:entry {:of block:a :key "N1" :by :position})})))"#)
                .unwrap()
                .as_slice(),
            [Step::Retract(_)]
        ));
        assert!(matches!(
            steps("(rule (retract (xyz.n {:of ?b :entry (:entry {:of ?x :key ?p :by :position})})) (xyz.c {:of ?b :at ?p :on ?x}))")
                .unwrap()
                .as_slice(),
            [Step::Induce(_)]
        ));
    }

    /// A retract through a concept by its entity alone reads each field
    /// of it apart and retracts what it read, a rule for each field: in
    /// a rule, among the premises; at the top level, as a write that
    /// runs once.
    #[test]
    fn it_retracts_every_field_of_a_concept_named_by_its_entity() {
        assert!(matches!(
            steps("(rule (retract (xyz.block {:of ?b :source ?s.1 :notebook ?n.1})) (xyz.remove {:of ?c :subject ?b}))")
                .unwrap()
                .as_slice(),
            [Step::Induce(_), Step::Induce(_)]
        ));
        assert!(matches!(
            steps("(rule (retract (xyz.block {:of block:1 :source ?s.1 :notebook ?n.1})))")
                .unwrap()
                .as_slice(),
            [Step::Write(_), Step::Write(_)]
        ));
        // Some fields named and not others is a write that leaves fields
        // out.
        assert!(matches!(
            steps(r#"(rule (retract (xyz.block {:of block:1 :source "x" :notebook ?n.1})))"#),
            Err(Error::Refused(why)) if why.contains("a write says every field")
        ));
    }

    #[test]
    fn it_names_one_entity_whatever_order_the_parts_of_an_id_are_in() {
        let entity = |text: &str| match steps(text).unwrap().as_slice() {
            [Step::Assert(statement)] => statement.this.clone(),
            other => panic!("one assertion: {other:?}"),
        };
        let one = entity(
            r#"(induce {:when #{({:a 1 :b "x"} entity-from ?e)}
                        :assert #{(:memory claim-one {:the :xyz.n/a :of ?e :is 1})}})"#,
        );
        assert!(one.as_str().starts_with("id:"));
        assert_eq!(
            one,
            entity(
                r#"(induce {:when #{({:b "x" :a 1} entity-from ?e)}
                            :assert #{(:memory claim-one {:the :xyz.n/a :of ?e :is 1})}})"#,
            )
        );
        assert_ne!(
            one,
            entity(
                r#"(induce {:when #{({:a 1 :b "y"} entity-from ?e)}
                            :assert #{(:memory claim-one {:the :xyz.n/a :of ?e :is 1})}})"#,
            )
        );
    }

    #[test]
    fn it_refuses_a_write_that_leaves_a_field_out() {
        // `?l.1` is how a field an expansion added and nothing binds reads.
        assert!(matches!(
            steps(
                "(rule (assert (xyz.todo {:of ?t :list ?l.1 :state :done})) (xyz.go {:of ?t :on :yes}))"
            ),
            Err(Error::Refused(_))
        ));
        assert!(matches!(
            steps("(rule (assert (xyz.todo {:of todo:1 :list ?l.1 :state :done})))"),
            Err(Error::Refused(_))
        ));
    }

    #[test]
    fn it_refuses_a_variable_only_unless_names() {
        assert!(matches!(
            steps(
                "(rule (report (xyz.a {:of ?a :n ?n})) (xyz.a {:of ?a :n ?n}) (unless (xyz.b {:of ?a :n ?m})))"
            ),
            Err(Error::Refused(_))
        ));
        assert!(
            steps("(rule (report (xyz.a {:of ?a :n ?n})) (xyz.a {:of ?a :n ?n}) (unless (xyz.b {:of ?a :n _})))")
                .is_ok()
        );
    }

    /// A cell of a type the notation has no word for would be left out of what
    /// a read gives, without a word.
    #[test]
    fn it_knows_every_cell_a_source_of_rows_gives() {
        for name in RESOLVERS.into_iter().chain(KEY_FORMULAS) {
            let schema = source_schema(name).expect("a schema of the engine");
            let given: Vec<_> = schema.iter().map(|(cell, _)| cell.to_string()).collect();
            let known = cells(name).expect("a source of rows");
            assert!(!given.is_empty(), "{name}");
            for cell in &given {
                assert!(known.contains_key(cell), "{name} gives {cell}");
            }
            assert_eq!(known.len(), given.len(), "{name}");
        }
    }

    #[test]
    fn it_refuses_a_report_of_what_no_premise_binds() {
        assert!(matches!(
            steps("(rule (report (xyz.a {:of ?a :n ?m})) (xyz.a {:of ?a :n ?n}))"),
            Err(Error::Refused(_))
        ));
    }
}
