//! Lowering: a rule about syntax, as its author writes it, made the
//! ordinary `deduce` rules the engine evaluates.
//!
//! An author reads a form by a pattern after a backtick and concludes
//! forms by templates after one:
//!
//! ```clj
//! (rule (deduce (?f :app-do/assert* ?fact))
//!   (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
//!   (?effects collection-member ?effect)
//!   (?effect = `(assert ?fact)))
//! ```
//!
//! Nothing in it says how a form is kept, and how it is kept is not as
//! any other fact is: a form is a tree the driver holds, and each
//! pattern of the form's word is matched against it once, outside the
//! engine, by the notation's matcher
//! ([`every`](crate::pattern::every::every)). The pattern is not
//! rewritten for the engine: it is kept as its author wrote it
//! ([`Pattern::tree`]), so what a pattern can say is what the matcher
//! reads, and nothing is refused here for being hard to say. What is
//! kept of the form is what the rest of a rule reads, as facts:
//!
//! - that the form fits a pattern ([`Pattern::fits`]);
//! - what each variable of the pattern took, where a premise or a
//!   conclusion of the rule's own reads it ([`Pattern::part`]): one
//!   form as the value its tree is kept as ([`Syntax::node`]), the
//!   parts not named as a list of them, the fields not named as a
//!   record ([`Takes`]);
//! - each way the form fits, an entity the parts are facts of, where a
//!   pattern that fits in several ways binds several things that have to
//!   be told together ([`Pattern::way`]).
//!
//! So a premise that reads a form is lowered to reads of those facts,
//! and no rule takes the value of a whole form apart. A pattern two
//! rules write the same and read the same is kept once ([`Pattern::id`]).
//!
//! A template of what a rule concludes about a form by one of the
//! notation's own relations ([`Conclusion`]) is not built by the engine
//! either. Nothing reads those relations but the driver, so the rule
//! concludes what fills the template, `{:by "template" :is [values] :of
//! [ways]}`, and the driver fills it by the notation's fill
//! ([`fill_in`](crate::pattern::fill_in)) ([`Head`]). A variable that
//! is a part a pattern took and that only such templates name beside it
//! is not kept at all: the driver takes it from the way the form was
//! matched. Nothing a rule concludes says which rule it is: its name is
//! no part of it, and the driver is told which rule concluded by a copy
//! of the rule it compiles in its place ([`origin`]).
//!
//! A run the rule reads only member by member,
//! `(?facts collection-member ?fact)`, is kept as a fact a member and
//! not as a list, and that premise is a read of those facts
//! ([`Pattern::members`]): the matcher has the members in hand, and the
//! engine takes no list apart.
//!
//! A template of a relation of the author's own is the value its form
//! is kept as, built by the engine from what the premises bind: a
//! variable only the templates name is the node of a variable that says
//! it is the expansion's own ([`FRESH`]). The engine builds a value from
//! parts in order, so such a template is held to what that can say, and
//! what it cannot is refused as not yet supported on the engine.
//!
//! The pattern and each template are walked once here, to say what each
//! variable holds and to refuse, by name, a rule that could take no
//! form or fill no template: a variable that is one form in one place
//! and several in another, `...` inside a pattern or a template that is
//! itself repeated, a repeat of nothing, a variable only a template
//! names once. Nothing is lowered to a rule that means something else.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;
use dialog_corpus::tree::APPROVED_WITH;
use dialog_query::formula::name::engine;

use super::mark::{Mark, marks};
use super::names;
use super::spelling::{self, Kept};
use crate::pattern::optional::expands;
use crate::pattern::optional::of_syntax;
use crate::pattern::{REST, collected, field_name, optional_last, rest, rest_of};
use crate::phase::claim::{APPROVED, Claim};
use crate::phase::primitive::CONSTRAINTS;
use crate::phase::{self, Core, Kind};
use crate::primitive::{MEMORY, QUASIQUOTE, QUOTE};
use crate::syntax::{Parameters, Syntax, WHILE};
use crate::{Error, syntax};

pub(super) mod tested;
pub mod whole;

/// The relation an author reads the form a rule is about by.
pub const FORM: &str = "syntax-form";

/// The layer the facts of a form are held in while the rules are asked
/// about it: a store in memory, read as the session's own layer.
pub const LAYER: &str = "session";

/// The relation a form is said to fit a pattern by, the pattern as text:
/// what a rule that leaves a shape to another, `(unless (?f :syntax-form
/// `pattern))`, reads under its `unless`. A pattern over a form is
/// several premises and the engine negates one, so the pattern is a rule
/// of its own that concludes this, and the rule negates the one fact.
pub const FITS: &str = "syntax-rule/fits*";

/// The claims of the relations the lowered rules read and conclude: a
/// form's facts, the patterns it is said to fit, and what a rule
/// concludes about a form.
pub const CLAIMS: &str = r#"
(concept :syntax-rule/fits :the syntax.rule/fits :as text)
(concept :syntax-rule/expansion :the syntax.rule/expansion :as any)
(concept :syntax-rule/concept :the syntax.rule/concept :as any)
(concept :syntax-rule/induction :the syntax.rule/induction :as any)
(concept :syntax-rule/deduction :the syntax.rule/deduction :as any)
(concept :syntax-rule/error :the syntax.rule/error :as any)
(concept :syntax-rule/warning :the syntax.rule/warning :as any)
(concept :syntax-rule/origin :the syntax.rule/origin :as any)
"#;

/// The namespaces of the relations the driver keeps for itself, as a
/// relation is written and as the attribute it is kept under: what the
/// lowered rules conclude about a form and the copies say
/// (`syntax-rule/…`), what is kept of a form that fits a pattern
/// (`syntax-match/…`), and the form as the engine reads it whole
/// (`syntax-form/…`). The driver writes them and reads them, and trusts
/// what it reads: no rule and no claim an author writes names one
/// ([`owned`]).
pub const OWNED: [&str; 6] = [
    "syntax-rule/",
    "syntax.rule/",
    "syntax-match/",
    "syntax.match/",
    "syntax-form/",
    "syntax.form/",
];

/// The first name in `tree` that is under a namespace the driver keeps
/// for itself ([`OWNED`]), as it is written: a relation, a word or a key,
/// wherever it stands, inside a quote or a backtick too, and a text where
/// one names a relation, in a claim, after `:the` or in the place of the
/// relation of a fact. Any other text is what its author says. A rule
/// that could conclude such a relation could say what the driver alone
/// says, which rule concluded among it, and one that could read it would
/// read what the driver keeps of a form and not what the form is.
pub(super) fn owned(tree: &Syntax) -> Option<String> {
    let is = |name: &str| {
        let name = name.trim_start_matches(':');
        OWNED.iter().any(|namespace| name.starts_with(namespace))
    };
    // Each part, with whether a text there names a relation.
    let claim = tree.bare().applies() == Some("concept");
    let mut open = vec![(tree, claim)];
    while let Some((node, names)) = open.pop() {
        match node {
            Syntax::Reference(name) if is(name) => return Some(name.clone()),
            Syntax::Constant(Value::Entity(entity)) => {
                let name = entity.as_str();
                let name = name.strip_suffix(':').unwrap_or(name);
                if is(name) {
                    return Some(format!(":{name}"));
                }
            }
            Syntax::Constant(Value::String(text)) if names && is(text) => {
                return Some(text.clone());
            }
            Syntax::Constant(Value::Symbol(symbol)) => {
                let name = symbol.to_string();
                if is(&name) {
                    return Some(name);
                }
            }
            Syntax::Application(operator, operand) => {
                if let Some(name) = operand.terms.keys().find(|name| is(name)) {
                    return Some(name.clone());
                }
                let word = matches!(**operator, Syntax::Reference(_));
                open.push((operator, true));
                for (at, item) in operand.items.iter().enumerate() {
                    let after = at.checked_sub(1).and_then(|at| operand.items.get(at));
                    let the = after.and_then(Syntax::as_label) == Some("the");
                    open.push((item, claim || the || (at == 0 && !word)));
                }
                for (key, term) in &operand.terms {
                    open.push((term, claim || key == "the"));
                }
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    open.push((key, true));
                    let the = matches!(key, Syntax::Reference(name) if name == "the")
                        || key.as_label() == Some("the");
                    open.push((value, claim || the));
                }
            }
            Syntax::Tuple(items) => open.extend(items.iter().map(|item| (item, claim))),
            Syntax::Said(form, said) => {
                open.push((form, false));
                for said in said {
                    if is(&said.key) {
                        return Some(format!("@{}", said.key));
                    }
                    open.extend(said.values.iter().map(|value| (value, false)));
                }
            }
            _ => {}
        }
    }
    None
}

/// The relation the copy of a lowered rule compiled in its place concludes
/// ([`origin`]): about a form, what the rule concluded, by which
/// relation, and which rule it is.
pub const ORIGIN: &str = "syntax-rule/origin*";

/// The relation the copy of a rule that reads `:syntax-origin*` concludes
/// in the place of [`ORIGIN`]: such a rule is asked after the others,
/// with what they concluded given beside the forms ([`READ`]), so its
/// copy answers a query of its own.
pub const LATER: &str = "syntax-rule/later*";

/// The claim of [`LATER`], beside [`CLAIMS`] where a rule reads the
/// origin.
pub const LATER_CLAIMS: &str = "(concept :syntax-rule/later :the syntax.rule/later :as any)\n";

/// The relation a rule about syntax reads which rule concluded what of
/// a form by, as its author writes it:
/// `(?f :syntax-origin* {:concluded ?what :rule ?rule})`. By which
/// relation it was concluded is read from that relation, which is given
/// beside it: `(?f :syntax-expansion* ?what)`.
pub const READ: &str = "syntax-origin*";

/// The attribute the rows of [`READ`] are given under: the notation's
/// own, which no document writes and no rule concludes.
pub const READ_ATTRIBUTE: &str = "dialog.syntax/origin";

/// The claims of [`READ`] and of each relation of the notation's own a
/// rule concludes about a form ([`Conclusion::attribute`]), beside
/// [`CLAIMS`] where a rule reads one of them.
pub const READ_CLAIMS: &str = r#"
(concept :syntax-origin* :the dialog.syntax/origin :as any)
(concept :syntax-expansion* :the dialog.syntax/expansion :as any)
(concept :syntax-concept* :the dialog.syntax/concept :as any)
(concept :syntax-induction* :the dialog.syntax/induction :as any)
(concept :syntax-deduction* :the dialog.syntax/deduction :as any)
(concept :syntax-error* :the dialog.syntax/error :as any)
(concept :syntax-warning* :the dialog.syntax/warning :as any)
"#;

/// The field of what [`ORIGIN`] holds that says what was concluded.
pub const ORIGIN_CONCLUDED: &str = "concluded";
/// The field of what a copy concludes that says by which relation the
/// rule concluded: [`Conclusion::kind`]. The driver reads it, and it is
/// no field of what a rule reads by [`READ`].
pub const ORIGIN_KIND: &str = "kind";
/// The field that says which rule: what the copy was made with.
pub const ORIGIN_RULE: &str = "rule";

/// The copy of the lowered rule `rule` that says which rule concluded:
/// the same premises, and in place of `(?f :syntax-rule/expansion*
/// value)` the conclusion `(?f :syntax-rule/origin* {concluded: value,
/// kind: "expansion", rule: marker})`; where `value` is the record the
/// inversion's lowering writes, `{by: … is: … of: …}`, `kind` and `rule`
/// are fields of it and there is no `concluded`. `None` for a rule that concludes
/// no relation of the notation's own about a form.
///
/// A rule cannot say which rule it is, its entity being of its own
/// form, so the driver compiles this copy in its place and asks the
/// copy: one query answers every relation the rules conclude, each row
/// with its rule. The copy is no part of what tells a rule from another.
pub(super) fn origin(rule: &Syntax, marker: &str, eval: super::Eval, by: &str) -> Option<Syntax> {
    let operand = rule
        .operand()
        .filter(|_| rule.applies() == Some(Kind::Deduce.word()))?;
    let (head, premises) = operand.items.split_first()?;
    let (subject, relation, value) = phase::fact_parts(head)?;
    let label = relation.as_label()?;
    let conclusion = Conclusion::ALL
        .into_iter()
        .find(|conclusion| conclusion.concluded() == label)?;
    let kind = Syntax::Constant(Value::String(conclusion.kind().into()));
    let marker = Syntax::Constant(Value::String(marker.into()));
    // Where the rule concludes a record of its own, what fills a
    // template, the two fields are written into it: one record is built
    // for a row and not two.
    let said = match value {
        Syntax::Map(mut entries)
            if eval == super::Eval::Inverted
                && entries.iter().all(|(key, _)| {
                    matches!(key, Syntax::Reference(name) if ["by", "is", "of"].contains(&name.as_str()))
                }) =>
        {
            entries.push((phase::member_key(ORIGIN_KIND), kind));
            entries.push((phase::member_key(ORIGIN_RULE), marker));
            Syntax::Map(entries)
        }
        value => record(
            vec![
                (ORIGIN_CONCLUDED, value),
                (ORIGIN_KIND, kind),
                (ORIGIN_RULE, marker),
            ],
            None,
        ),
    };
    let mut items = vec![fact(subject?, by, said)];
    items.extend(premises.iter().cloned());
    Some(Syntax::Application(
        Box::new(Syntax::Reference(Kind::Deduce.word().to_string())),
        Parameters {
            items,
            terms: operand.terms.clone(),
        },
    ))
}

/// Whether the lowered rule `rule` concludes something about a form by
/// one of the relations the driver reads back ([`Conclusion::concluded`]),
/// read as loosely as it can be: its first part names one. Every such
/// rule has a copy ([`origin`]), and one without would conclude a
/// relation nothing asks, its conclusions gone with nothing said.
pub(super) fn concludes(rule: &Syntax) -> bool {
    let Some(head) = rule.operand().and_then(|operand| operand.items.first()) else {
        return false;
    };
    let mut open = vec![head];
    while let Some(node) = open.pop() {
        match node {
            Syntax::Application(operator, operand) => {
                open.push(operator);
                open.extend(&operand.items);
            }
            Syntax::Tuple(items) => open.extend(items),
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    open.push(key);
                    open.push(value);
                }
            }
            other => {
                if let Some(label) = other.as_label()
                    && Conclusion::ALL
                        .into_iter()
                        .any(|conclusion| conclusion.concluded() == label)
                {
                    return true;
                }
            }
        }
    }
    false
}

/// `node` with each variable named by `name`.
pub(super) fn respelled(node: &Syntax, name: &mut dyn FnMut(&str) -> String) -> Syntax {
    match node {
        Syntax::Variable(written) => Syntax::Variable(name(written)),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(respelled(operator, name)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| respelled(item, name))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(key, term)| (key.clone(), respelled(term, name)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (respelled(key, name), respelled(value, name)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| respelled(item, name)).collect())
        }
        Syntax::Said(form, said) => Syntax::Said(
            Box::new(respelled(form, name)),
            said.iter()
                .map(|said| syntax::Said {
                    key: said.key.clone(),
                    values: said
                        .values
                        .iter()
                        .map(|value| respelled(value, name))
                        .collect(),
                })
                .collect(),
        ),
        Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => node.clone(),
    }
}

/// `node` with its variables named by the order they are first met in,
/// `names` those met so far.
pub(super) fn numbered(node: &Syntax, names: &mut Vec<String>) -> Syntax {
    respelled(node, &mut |name| {
        let at = names
            .iter()
            .position(|known| known == name)
            .unwrap_or_else(|| {
                names.push(name.to_string());
                names.len() - 1
            });
        at.to_string()
    })
}

impl Read {
    /// The relations its premises read, those under `unless` among them.
    pub(super) fn reads(&self) -> impl Iterator<Item = &str> {
        self.core
            .when
            .iter()
            .chain(self.core.unless.iter().flatten())
            .filter_map(|member| {
                phase::fact_parts(&member.form).and_then(|(_, relation, _)| relation.as_label())
            })
    }

    /// The rule as its author wrote it, in one spelling for every way of
    /// writing it that differs by what its variables are called, by what
    /// its relations are called where they are kept under one attribute,
    /// or by the order of its premises, of what must not hold, of its
    /// conclusions or of the members of a set in one of them. Its name is
    /// no part of it.
    ///
    /// A rule whose variables take more steps to tell apart than the engine
    /// gives one is refused, as the engine refuses such a rule.
    pub(super) fn canonical(&self, kept: &Kept) -> Result<String, Error> {
        let core = &self.core;
        let parts = [
            core.when.iter().map(|member| &member.form).collect(),
            core.unless
                .iter()
                .flatten()
                .map(|member| &member.form)
                .collect(),
            core.assert.iter().map(|member| &member.form).collect(),
        ];
        spelling::spelled(&parts, kept)?.ok_or_else(|| {
            unsupported(format!(
                "{}: a rule whose variables are too symmetric: telling them apart takes more \
                 than {} steps",
                self.name
                    .as_deref()
                    .unwrap_or_else(|| { self.concludes.first().map_or("a rule", String::as_str) }),
                dialog_query::rule::canonical::SEARCH_BOUND
            ))
        })
    }
}

/// What a rule about syntax may conclude about a form by a relation of
/// the notation's own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Conclusion {
    /// `(?f :syntax-expansion* `form)`: a form compiled in its place,
    /// which may be a form a rule takes again.
    Expansion,
    /// `(?f :syntax-concept* `(concept …))`: a claim the form stands for.
    Claim,
    /// `(?f :syntax-induction* `(induce …))`: an induction it stands for.
    Induction,
    /// `(?f :syntax-deduction* `(deduce …))`: a deduction it stands for.
    Deduction,
    /// `(?f :syntax-error* "why")`: the form is refused.
    Error,
    /// `(?f :syntax-warning* "what")`: said of the form, which stands.
    Warning,
}

impl Conclusion {
    /// Every conclusion, in the order the forms a form stands for are
    /// given in: its claims, its inductions, then its deductions.
    pub const ALL: [Conclusion; 6] = [
        Conclusion::Expansion,
        Conclusion::Claim,
        Conclusion::Induction,
        Conclusion::Deduction,
        Conclusion::Error,
        Conclusion::Warning,
    ];

    /// The relation an author concludes it by.
    pub fn written(self) -> &'static str {
        match self {
            Conclusion::Expansion => "syntax-expansion*",
            Conclusion::Claim => "syntax-concept*",
            Conclusion::Induction => "syntax-induction*",
            Conclusion::Deduction => "syntax-deduction*",
            Conclusion::Error => "syntax-error*",
            Conclusion::Warning => "syntax-warning*",
        }
    }

    /// The relation a lowered rule concludes it by.
    pub fn concluded(self) -> &'static str {
        match self {
            Conclusion::Expansion => "syntax-rule/expansion*",
            Conclusion::Claim => "syntax-rule/concept*",
            Conclusion::Induction => "syntax-rule/induction*",
            Conclusion::Deduction => "syntax-rule/deduction*",
            Conclusion::Error => "syntax-rule/error*",
            Conclusion::Warning => "syntax-rule/warning*",
        }
    }

    /// The attribute what is concluded by it is given under to a rule
    /// that reads the relation ([`READ_CLAIMS`]): the notation's own,
    /// which no document writes.
    pub fn attribute(self) -> &'static str {
        match self {
            Conclusion::Expansion => "dialog.syntax/expansion",
            Conclusion::Claim => "dialog.syntax/concept",
            Conclusion::Induction => "dialog.syntax/induction",
            Conclusion::Deduction => "dialog.syntax/deduction",
            Conclusion::Error => "dialog.syntax/error",
            Conclusion::Warning => "dialog.syntax/warning",
        }
    }

    /// Whether what is concluded by it is compiled: an expansion, a
    /// claim, an induction or a deduction, and not what is said of the
    /// form.
    pub fn compiles(self) -> bool {
        !matches!(self, Conclusion::Error | Conclusion::Warning)
    }

    /// What the copy of a rule says of the relation the rule concludes
    /// by: its name with no namespace and no star.
    pub fn kind(self) -> &'static str {
        match self {
            Conclusion::Expansion => "expansion",
            Conclusion::Claim => "concept",
            Conclusion::Induction => "induction",
            Conclusion::Deduction => "deduction",
            Conclusion::Error => "error",
            Conclusion::Warning => "warning",
        }
    }

    /// The conclusion of the kind `kind` ([`Conclusion::kind`]).
    pub fn of_kind(kind: &str) -> Option<Conclusion> {
        Conclusion::ALL
            .into_iter()
            .find(|conclusion| conclusion.kind() == kind)
    }

    /// The conclusion an author's relation `label` is.
    pub(super) fn of(label: &str) -> Option<Conclusion> {
        Conclusion::ALL
            .into_iter()
            .find(|conclusion| conclusion.written() == label)
    }
}

/// The field that says a variable of a template is the expansion's own:
/// one no pattern and no premise of the rule names. Such a variable is
/// new at each use of the rule, so the value a template builds for it is
/// the node of a variable with this field beside its name, and whoever
/// reads the value back names it apart for the use it stands in.
pub const FRESH: &str = "fresh";

/// The type of the node a template builds where it writes `(option ?name)`
/// of a variable that may hold nothing: under `value` what the variable
/// holds, and no `value` where it holds nothing; or under `values` the list
/// of it, or of nothing. It stands in what the engine gives alone: read back, it is the value, or the key it is under is
/// left out.
pub const LEFT_OUT: &str = "left-out";

/// The type of the node a template builds where it spreads the set a
/// premise gathered among the parts of a call, a list or a set: under
/// `members` that set. Read back, it is each member in its place. It spreads
/// the parts of a template written once for each part too, where one form
/// stands in each: under [`BESIDE`] the list of those forms.
pub const SPREAD: &str = "spread";

/// The type of the node that stands for one form in each part a template
/// writes: under `at` its place in the list of them beside the parts
/// ([`SPREAD`]).
pub const BESIDE: &str = "beside";

/// The relation of an expansion written with no star. A form may have
/// several expansions, which is what the star says, so a rule that says
/// it has the one is refused where it is written ([`starless`]).
const STARLESS: &str = "syntax-expansion";

/// The formula that reads each member of a collection.
const MEMBER: &str = "collection-member";

/// The words a premise gathers the values of a relation by.
pub(super) const FOLDS: [&str; 2] = ["distinct", "count"];

/// A refusal of what the lowering cannot say yet.
fn unsupported(what: impl std::fmt::Display) -> Error {
    Error::Refused(format!("{what} is not yet supported on the engine"))
}

/// The refusal of a conclusion that is no fact of a form.
fn refusal(conclusion: &Syntax) -> Error {
    unsupported(format!(
        "{conclusion}: a conclusion that is no fact of a form (a refusal is concluded as \
         `(?f :syntax-error* \"why\")`)"
    ))
}

/// The relation a refusal of a part is written by beside the fact it is.
const REFUSAL: &str = "refusal";

/// The part, the reason and the code of `(refusal ?part "why" :code)`.
fn refusal_parts(conclusion: &Syntax) -> Option<(&Syntax, &Syntax, Option<&Syntax>)> {
    let parts = conclusion.operand()?;
    let (part, why, code) = match parts.items.as_slice() {
        [part, why] => (part, why, None),
        [part, why, code] => (part, why, Some(code)),
        _ => return None,
    };
    let says = matches!(why, Syntax::Constant(Value::String(_))) && parts.terms.is_empty();
    says.then_some((part, why, code))
}

/// `(refusal ?part "why" :code)` as the fact it is,
/// `(?f :syntax-error* {:at ?part :reason "why" :code :code})`, of the form
/// `subject` that the rule reads.
fn refusal_fact(conclusion: &Syntax, subject: Option<&Syntax>) -> Result<Syntax, Error> {
    let (part, why, code) = refusal_parts(conclusion).ok_or_else(|| refusal(conclusion))?;
    let Some(subject) = subject else {
        return Err(Error::Refused(format!(
            "{conclusion}: a refusal is of the one form its rule reads, and this rule reads none \
             or several: write `(?f :{} {{:at ?part :reason \"why\"}})`",
            Conclusion::Error.written()
        )));
    };
    // The part is written as syntax, `(rule ?head)`, as in a template.
    let part = match part {
        Syntax::Application(..) if part.applies() != Some(QUASIQUOTE) => {
            phase::apply(QUASIQUOTE, vec![part.clone()])
        }
        part => part.clone(),
    };
    let mut said = vec![(label("at")?, part), (label("reason")?, why.clone())];
    if let Some(code) = code {
        said.push((label("code")?, code.clone()));
    }
    Ok(Syntax::Application(
        Box::new(subject.clone()),
        Parameters {
            items: vec![label(Conclusion::Error.written())?, Syntax::Map(said)],
            terms: Default::default(),
        },
    ))
}

fn label(name: &str) -> Result<Syntax, Error> {
    let entity = format!("{name}:").parse();
    let entity = entity.map_err(|error| Error::Refused(format!("{name}: {error}")))?;
    Ok(Syntax::Constant(Value::Entity(entity)))
}

/// Refuses the error `conclusion` where the code it says is none an author may
/// choose: a caller tells one refusal from another by it, so it is written
/// out, with a namespace that is not the notation's.
fn coded(conclusion: &Syntax) -> Result<(), Error> {
    let Some((_, relation, Syntax::Map(said))) = phase::fact_parts(conclusion) else {
        return Ok(());
    };
    if relation.as_label() != Some(Conclusion::Error.written()) {
        return Ok(());
    }
    let code = said.iter().find(|(key, _)| key.as_label() == Some("code"));
    match code {
        Some((_, code)) if !code.as_label().is_some_and(|code| code.contains('/')) => {
            Err(Error::Refused(format!(
                "{conclusion} refuses with the code {code}, and a refusal's code is a namespaced \
                 keyword its author chooses, `:svg/unknown-element`: a code without a namespace \
                 is the notation's"
            )))
        }
        _ => Ok(()),
    }
}

/// The refusal of `fact`, which names the relation of an expansion with
/// no star.
fn starless(fact: &Syntax) -> Error {
    Error::Refused(format!(
        "{fact}: a form may have several expansions, so the relation is written with a star, \
         `:{}`",
        Conclusion::Expansion.written()
    ))
}

/// Whether `node` is `...`, the key of a map that stands before what
/// takes the entries not named. Among the parts of a call or a list
/// and the members of a set, `...` and the form after it are one node
/// ([`rest_of`]).
pub(super) fn dots(node: &Syntax) -> bool {
    matches!(node, Syntax::Reference(name) if name == REST)
}

impl Conclusion {
    /// Refuse `written`, what a rule concludes by `label`, where it is a
    /// form written with no backtick: it would be read as a value, and a
    /// form is no value.
    fn written_as_syntax(self, label: &str, written: &Syntax) -> Result<(), Error> {
        let form = match written {
            Syntax::Application(..) => written.applies() != Some(QUOTE),
            // One that holds syntax alone was given its backtick by [`as_template`].
            Syntax::Tuple(_) | Syntax::Map(_) => self == Conclusion::Expansion && is_value(written),
            _ => false,
        };
        if matches!(self, Conclusion::Error | Conclusion::Warning) || !form {
            return Ok(());
        }
        Err(Error::Refused(format!(
            "{written} is the form `:{label}` gives, and a template is syntax, written after a \
             backtick: `(?f :syntax-expansion* `(assert (?who :app/greeting ?text)))`"
        )))
    }
}

/// The syntax a backtick holds; `None` for anything else.
fn held(part: &Syntax) -> Option<&Syntax> {
    let operand = part
        .operand()
        .filter(|_| part.applies() == Some(QUASIQUOTE))?;
    match operand.items.as_slice() {
        [tree] if operand.terms.is_empty() => Some(tree),
        _ => None,
    }
}

/// `fact` with no layer named, where the one it names is `:memory`: a form
/// being compiled is there, with all that rules say of it, so the rule is
/// the one that leaves `:in` out. Any other layer is refused, as nothing of
/// a form is in it.
fn in_memory(fact: &Syntax) -> Result<Syntax, Error> {
    let Some(layer) = phase::applied_layer(fact) else {
        return Ok(fact.clone());
    };
    if layer.as_label() != Some(MEMORY) {
        return Err(Error::FormLayer(fact.to_string(), layer.to_string()));
    }
    let mut fact = fact.clone();
    if let Some(operand) = fact.operand_mut() {
        operand.items.truncate(operand.items.len() - 2);
    }
    Ok(fact)
}

/// `node` with what each backtick in it holds as a tree a form is matched
/// with ([`Syntax::structured`]).
fn as_parts(node: &Syntax) -> Syntax {
    match node {
        Syntax::Application(..) if node.applies() == Some(QUASIQUOTE) => node.structured(),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(as_parts(operator)),
            Parameters {
                items: operand.items.iter().map(as_parts).collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(name, term)| (name.clone(), as_parts(term)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (as_parts(key), as_parts(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(as_parts).collect()),
        other => other.clone(),
    }
}

/// `conclusion` with a backtick before the element or the map it gives as an
/// expansion with none, `[:svg {:viewBox ?box}]`: what a form expands to is
/// syntax, with the backtick and without. A stored rule says it without
/// ([`super::stored`]).
fn as_template(conclusion: &Syntax) -> Syntax {
    let expands = |label: &str| Conclusion::of(label) == Some(Conclusion::Expansion);
    let mut conclusion = conclusion.clone();
    let gives = phase::fact_parts(&conclusion)
        .is_some_and(|(_, relation, _)| relation.as_label().is_some_and(expands));
    if gives
        && let Some(written) = (conclusion.operand_mut()).and_then(|parts| parts.items.get_mut(1))
        && matches!(written, Syntax::Tuple(_) | Syntax::Map(_))
        && let Some(tree) = unmarked(written)
    {
        *written = phase::apply(QUASIQUOTE, vec![tree]);
    }
    conclusion
}

/// Whether `written` can only be a value, which no form expands to: a map or a
/// variable with a type stands in it. What a quote holds is a form as written,
/// so `[:b '?y ?x]` is syntax.
fn is_value(written: &Syntax) -> bool {
    match written {
        Syntax::Map(_) => true,
        Syntax::Tuple(items) => items.iter().any(is_value),
        Syntax::Application(..) => match rest_of(written) {
            Some(taken) => is_value(taken),
            None => phase::typed(written).is_some(),
        },
        _ => false,
    }
}

/// `value` as the syntax it says: a form in it has a backtick before it there,
/// or a quote, and none here. `None` where a part of it is a value alone, as a
/// variable with a type is.
fn unmarked(value: &Syntax) -> Option<Syntax> {
    let each = |parts: &[Syntax]| parts.iter().map(unmarked).collect::<Option<Vec<_>>>();
    Some(match value {
        Syntax::Application(_, parts) => {
            if let Some(taken) = rest_of(value) {
                return unmarked(taken).map(rest);
            }
            // One map is written as the parts of a call, `(quote {:a 1})`.
            let tree = match parts.items.as_slice() {
                [tree] if parts.terms.is_empty() => tree.clone(),
                [] => phase::called_record(parts),
                _ => return None,
            };
            match value.applies() {
                Some(QUASIQUOTE) => tree,
                Some(QUOTE) if fixed(&tree, false) => tree,
                _ => return None,
            }
        }
        Syntax::Tuple(items) => Syntax::Tuple(each(items)?),
        Syntax::Map(entries) => {
            let entry = |(key, value): &(Syntax, Syntax)| Some((key.clone(), unmarked(value)?));
            Syntax::Map(entries.iter().map(entry).collect::<Option<_>>()?)
        }
        Syntax::Said(..) => return None,
        other => other.clone(),
    })
}

/// Whether a backtick stands anywhere in `node`.
fn quoted(node: &Syntax) -> bool {
    match node {
        Syntax::Application(operator, operand) => {
            node.applies() == Some(QUASIQUOTE)
                || quoted(operator)
                || operand.items.iter().any(quoted)
                || operand.terms.values().any(quoted)
        }
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| quoted(key) || quoted(value)),
        Syntax::Tuple(items) => items.iter().any(quoted),
        _ => false,
    }
}

/// Whether `node` says one tree: no variable takes a part of it, and no
/// `...` takes several. A blank of a template is the blank it writes.
pub(super) fn fixed(node: &Syntax, blank: bool) -> bool {
    match node {
        Syntax::Variable(_) => false,
        Syntax::Blank => blank,
        Syntax::Reference(name) => name != REST,
        Syntax::Constant(_) => true,
        Syntax::Said(..) => false,
        Syntax::Application(operator, operand) => {
            fixed(operator, blank)
                && operand.items.iter().all(|item| fixed(item, blank))
                && operand.terms.values().all(|term| fixed(term, blank))
        }
        Syntax::Map(entries) => entries
            .iter()
            .all(|(key, value)| fixed(key, blank) && fixed(value, blank)),
        Syntax::Tuple(items) => items.iter().all(|item| fixed(item, blank)),
    }
}

/// The refusal of what is said of a form inside a rule: only a form of
/// the document defines something to say it of.
fn misplaced(said: &[syntax::Said]) -> Error {
    let key = said.first().map_or("", |said| said.key.as_str());
    Error::MisplacedSaid(format!("@{key}"))
}

/// `'tree`: the value `tree` is kept as, a constant.
fn quote(tree: &Syntax) -> Syntax {
    phase::apply(QUOTE, vec![tree.clone()])
}

/// A record of `fields`, and what takes the fields it does not name.
fn record(fields: Vec<(&str, Syntax)>, rest: Option<Syntax>) -> Syntax {
    let mut entries: Vec<(Syntax, Syntax)> = fields
        .into_iter()
        .map(|(name, value)| (phase::member_key(name), value))
        .collect();
    if let Some(rest) = rest {
        entries.push((Syntax::Reference(REST.into()), rest));
    }
    Syntax::Map(entries)
}

/// The record a node of `kind` is kept as, with `fields`: every field
/// the node has, so that the record is the same pattern where a record
/// is read open, in a fact, and where it is read whole, in what a
/// formula gives.
fn kept(kind: &str, mut fields: Vec<(&str, Syntax)>) -> Syntax {
    fields.push(("type", phase::keyword(kind)));
    record(fields, None)
}

/// The list of `items`, and what takes the items after them.
fn list(mut items: Vec<Syntax>, rest: Option<Syntax>) -> Syntax {
    if let Some(rest) = rest {
        items.push(self::rest(rest));
    }
    Syntax::Tuple(items)
}

/// `(subject :relation value)`.
fn fact(subject: &Syntax, relation: &str, value: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(subject.clone()),
        Parameters {
            items: vec![phase::keyword(relation), value],
            terms: Default::default(),
        },
    )
}

/// The members of a set or the parts of a list as a pattern and a
/// template read them: the parts before `... form`, the form,
/// `Some(None)` where it is `_`, as of `...` with nothing after it, and
/// the parts written after that, the last ones.
struct Run<'a> {
    before: Vec<&'a Syntax>,
    rest: Option<Option<&'a Syntax>>,
    after: Vec<&'a Syntax>,
}

impl Run<'_> {
    /// This run where nothing may be written after `... rest`.
    fn closed(self, of: &Syntax) -> Result<Self, Error> {
        match self.after.is_empty() {
            true => Ok(self),
            false => Err(unsupported(format!(
                "{of}: a part written after `... rest`"
            ))),
        }
    }
}

/// `parts` as a run.
fn run<'a>(parts: Vec<&'a Syntax>) -> Run<'a> {
    match parts.iter().position(|part| rest_of(part).is_some()) {
        None => Run {
            before: parts,
            rest: None,
            after: Vec::new(),
        },
        Some(at) => Run {
            rest: Some(rest_of(parts[at]).filter(|rest| **rest != Syntax::Blank)),
            after: parts[at + 1..].to_vec(),
            before: parts[..at].to_vec(),
        },
    }
}

/// The entries of the struct of field names a call is applied to alone,
/// `(app/do {:effect ?e ... ?keys})`.
pub(super) fn struct_call(operand: &Parameters) -> Option<&[(Syntax, Syntax)]> {
    let [fields @ Syntax::Map(entries)] = operand.items.as_slice() else {
        return None;
    };
    (!crate::select::is_set(fields)
        && !entries.is_empty()
        && entries
            .iter()
            .all(|(key, _)| dots(key) || field_name(key).is_some()))
    .then_some(entries.as_slice())
}

/// What a variable of a pattern takes of a form that fits, as the
/// notation's matcher binds it ([`crate::pattern::Binding`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Takes {
    /// One form.
    One,
    /// Several forms in order: the parts of a list or the members of a
    /// set after `...`, or what a variable of a pattern written after
    /// `...` took of each part.
    Many,
    /// The members of a set a variable alone took, `#{... ?rest}`: one
    /// set.
    Set,
    /// The fields of a call, or the entries of a map, that a
    /// struct does not name, each under its label.
    Row,
}

/// How the value a rule concludes for a variable of a template is read
/// where the template is filled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reads {
    /// A part a pattern took, kept as a fact ([`Pattern::kept`]).
    Part(Takes),
    /// The set a premise gathers, `(distinct ?x)`: its members.
    Gathered,
    /// What a premise that is no pattern binds: a list or a set of the
    /// engine is its items, and anything else the one form its value
    /// keeps.
    Other,
}

/// What a variable holds, by where a pattern or a premise binds it.
type Holds = Reads;

/// What an author's rule says, before any of it is lowered.
#[derive(Clone, Debug)]
pub(super) struct Read {
    /// The core form the rule is.
    pub(super) core: Core,
    /// What its author calls the rule, where they call it anything. A
    /// name is said about a rule and is no part of it: it is in nothing
    /// the rule is lowered to.
    pub(super) name: Option<String>,
    /// The relations it concludes, as written.
    pub(super) concludes: Vec<String>,
    /// Whether a premise of it gathers values.
    pub(super) folds: bool,
    /// What the names its templates write mean, by the claims of its author
    /// ([`super::names`]).
    pub(super) names: Vec<Claim>,
}

impl Read {
    /// The patterns it reads a form by, each as written after its backtick.
    pub(super) fn patterns(&self) -> impl Iterator<Item = &Syntax> {
        (self.core.when.iter())
            .filter_map(|member| form_premise(&member.form))
            .filter_map(|(_, value)| held(value))
    }

    /// The keys it says may be missing in what it asserts.
    pub(super) fn marks(&self) -> Vec<Mark> {
        let said = self.core.assert.iter();
        said.filter(|member| expands(&member.form))
            .flat_map(|member| marks(&member.form))
            .collect()
    }
}

/// The rules about syntax of one text, read together: a premise that
/// reads a relation is lowered by which of the rules conclude it.
#[derive(Clone, Debug, Default)]
pub(super) struct Survey {
    /// The attributes of the relations that a rule which gathers
    /// concludes.
    gathered: BTreeSet<String>,
    /// The attributes of the relations by which a rule concludes a tree
    /// ([`tested::passed_on`]).
    passed: BTreeSet<String>,
    /// What each relation is kept under.
    kept: Kept,
}

impl Survey {
    /// What `rules` conclude, their relations kept as `kept` says.
    pub(super) fn of(rules: &[Read], kept: Kept) -> Survey {
        // What is concluded by a relation of the notation's own is read as
        // the driver gives it, in the layer of the forms, whichever rule
        // concludes it.
        let gathered = rules
            .iter()
            .filter(|rule| rule.folds)
            .flat_map(|rule| &rule.concludes)
            .filter(|relation| kept.reads_concluded(relation).is_none())
            .flat_map(|relation| kept.attributes(relation))
            .map(str::to_string)
            .collect();
        let passed = tested::passed_on(rules, &kept);
        Survey {
            gathered,
            passed,
            kept,
        }
    }

    /// Whether some rule concludes a tree by `relation`, by whichever
    /// name.
    pub(super) fn passes(&self, relation: &str) -> bool {
        self.kept
            .attributes(relation)
            .into_iter()
            .any(|the| self.passed.contains(the))
    }

    /// Whether a rule that gathers concludes `relation`, by whichever
    /// name.
    pub(super) fn gathers(&self, relation: &str) -> bool {
        self.kept
            .attributes(relation)
            .into_iter()
            .any(|the| self.gathered.contains(the))
    }

    /// `premise` as a rule reads it where the driver holds what it reads:
    /// a fact given of a form is in the layer of the forms ([`given`]). What
    /// a rule concludes is in memory, so a read of it names no layer; but
    /// beside such a read the engine gives a fold its value over nothing and
    /// says nothing of it, so a rule that gathers, `folds`, reads it in
    /// every layer. A premise whose author names a layer is as written.
    fn placed(&self, premise: &Syntax, folds: bool) -> Syntax {
        let relation = phase::fact_parts(premise).and_then(|(_, relation, _)| relation.as_label());
        let Some(relation) = relation.filter(|_| phase::applied_layer(premise).is_none()) else {
            return premise.clone();
        };
        let gives = tested::is_test(relation) || self.kept.reads_concluded(relation).is_some();
        match (gives, folds) {
            (true, _) => given(premise),
            (false, true) => placed(premise, Syntax::Blank),
            (false, false) => premise.clone(),
        }
    }

    /// What each relation is kept under.
    pub(super) fn kept(&self) -> &Kept {
        &self.kept
    }
}

/// The first fact of `form`, a `deduce`, that names `relation`, outside
/// a backtick and a quote.
pub(super) fn names<'a>(form: &'a Syntax, relation: &str) -> Option<&'a Syntax> {
    if matches!(form.applies(), Some(QUASIQUOTE | QUOTE)) {
        return None;
    }
    match form {
        Syntax::Application(_, operand) => {
            if operand.items.first().and_then(Syntax::as_label) == Some(relation) {
                return Some(form);
            }
            operand
                .items
                .iter()
                .chain(operand.terms.values())
                .find_map(|part| names(part, relation))
        }
        Syntax::Map(entries) => entries.iter().find_map(|(_, value)| names(value, relation)),
        _ => None,
    }
}

/// Whether `form` holds the relation `relation` anywhere, inside a
/// backtick or a quote too.
pub(super) fn mentions(form: &Syntax, relation: &str) -> bool {
    let holds = |part: &Syntax| mentions(part, relation);
    form.as_label() == Some(relation)
        || match form {
            Syntax::Application(operator, operand) => {
                holds(operator)
                    || operand
                        .items
                        .iter()
                        .chain(operand.terms.values())
                        .any(holds)
            }
            Syntax::Map(entries) => entries
                .iter()
                .any(|(key, value)| holds(key) || holds(value)),
            Syntax::Tuple(items) => items.iter().any(holds),
            _ => false,
        }
}

/// Whether `form` is written as a rule about syntax may be: as a
/// `deduce`, or as the `concept` that is one.
pub(super) fn written_as_rule(form: &Syntax) -> bool {
    matches!(form.bare().applies(), Some(word) if word == Kind::Deduce.word() || word == WHILE)
}

/// The name a rule that `form`, a rule about syntax, writes for the form it
/// is given would have among its parts, `:name :app/overdue`: every use of
/// the rule would write it, and it is no part of a rule
/// ([`phase::expand::named`]).
pub(super) fn template_named(form: &Syntax) -> Option<&Syntax> {
    in_templates(form, &phase::expand::named)
}

/// The refusal of a `deduce` with its head first, or a `deduce*`, that
/// `form`, a rule about syntax, writes for the form it is given
/// ([`phase::expand::word::deduce::in_template`]): every use of the rule
/// would be refused.
pub(super) fn template_retired(form: &Syntax) -> Option<Error> {
    in_templates(form, &phase::expand::word::deduce::in_template)
}

/// The refusal of a `(select …)` that `form`, a rule about syntax, writes for
/// the form it is given: every use of the rule would be refused.
pub(super) fn template_selects(form: &Syntax) -> Option<Error> {
    in_templates(form, &|made: &Syntax| {
        let operand = made.operand()?;
        (made.applies() == Some(crate::rule::SELECT)).then(|| crate::rule::selected(operand))
    })
}

/// The refusal of an `unless` of several facts that `form`, a rule about
/// syntax, writes ([`phase::negated::in_template`]).
pub(super) fn template_unless(form: &Syntax) -> Option<Error> {
    in_templates(form, &phase::negated::in_template)
}

/// The first answer of `ask` of a form that `form`, a rule about syntax,
/// writes in place of the one it is given.
fn in_templates<'a, T>(form: &'a Syntax, ask: &dyn Fn(&'a Syntax) -> Option<T>) -> Option<T> {
    let mut open = vec![form.bare()];
    while let Some(part) = open.pop() {
        match part {
            Syntax::Application(operator, operand) => {
                if let [relation, value, ..] = operand.items.as_slice()
                    && [Conclusion::Expansion, Conclusion::Deduction]
                        .iter()
                        .any(|made| relation.as_label() == Some(made.written()))
                    && value.applies() == Some("quasiquote")
                    && let Some(made) = value.operand().and_then(|quoted| quoted.items.first())
                    && let Some(found) = ask(made.bare())
                {
                    return Some(found);
                }
                open.push(operator);
                open.extend(&operand.items);
                open.extend(operand.terms.values());
            }
            Syntax::Map(entries) => {
                open.extend(entries.iter().flat_map(|(key, value)| [key, value]));
            }
            Syntax::Tuple(items) => open.extend(items),
            _ => {}
        }
    }
    None
}

/// The keyword `@name` says of `form`, where it says one.
fn name_said(form: &Syntax) -> Option<String> {
    let Syntax::Said(_, said) = form else {
        return None;
    };
    let name = said.iter().find(|said| said.key == "name")?;
    name.values.first()?.as_label().map(str::to_string)
}

/// The rule about syntax `form` is, read. What is said of it is no part of
/// it, and its `@name` is what it is called.
pub(super) fn read(form: &Syntax, prelude: &phase::Words) -> Result<Read, Error> {
    let form = &phase::fold::as_stored(&crate::rule::lenient(form))?;
    let name = name_said(form);
    let form = form.bare();
    let written = form;
    if let Some(name) = phase::expand::named(form) {
        return Err(Error::NameWithin(name.to_string()));
    }
    if let Some(fact) = names(written, STARLESS) {
        return Err(starless(fact));
    }
    // That two rules are approved together is a member's to say and none
    // of what a rule about syntax is given to read, in a template of one
    // no more than in its own facts.
    let claims = !super::approval::claims(written).is_empty();
    if claims || mentions(written, APPROVED) || mentions(written, APPROVED_WITH) {
        return Err(Error::Approves);
    }
    if written.applies() == Some(WHILE)
        && let Some(operand) = written.operand()
        && operand
            .items
            .iter()
            .any(|item| item.as_label() == Some("name"))
    {
        return Err(Error::Refused(format!(
            "{written} gives a `rule` a name: it is called by the relation it defines, and a \
             rule with a name of its own is written `deduce`"
        )));
    }
    let mut core = match Core::read(form).map_err(|(_, error)| error)? {
        Some(core) => core,
        // Written with its head first, it is the core form that
        // `deduce` or `concept` stands for.
        None if written_as_rule(form) => {
            if let Some(head) = form.operand().and_then(|operand| operand.items.first())
                && head.applies() == Some(REFUSAL)
                && refusal_parts(head).is_none()
            {
                return Err(refusal(head));
            }
            let steps = prelude.steps(form).map_err(|(_, error)| error)?;
            let made = steps.last().map(|step| &step.form).unwrap_or(form);
            Core::read(made)
                .map_err(|(_, error)| error)?
                .ok_or_else(|| Error::Refused(format!("{written} is no rule")))?
        }
        None => return Err(Error::Refused(format!("{written} is no rule about syntax"))),
    };
    // What a backtick holds is matched and filled with the struct a call is
    // applied to alone as the one part it is.
    for member in &mut core.assert {
        member.form = as_template(&member.form);
    }
    for member in core
        .when
        .iter_mut()
        .chain(core.unless.iter_mut().flatten())
        .chain(&mut core.assert)
    {
        member.form = as_parts(&in_memory(&member.form)?);
    }
    let mut subjects = (core.when.iter())
        .filter_map(|member| form_premise(&member.form))
        .map(|(subject, _)| subject);
    let subject = subjects
        .next()
        .filter(|first| subjects.all(|subject| subject == *first))
        .cloned();
    for member in &mut core.assert {
        if member.form.applies() == Some(REFUSAL) {
            member.form = refusal_fact(&member.form, subject.as_ref())?;
        }
        coded(&member.form)?;
    }
    if core.kind != Kind::Deduce {
        return Err(Error::Refused(format!(
            "{written} is no rule about syntax: a rule about syntax is a `deduce`"
        )));
    }
    if let Some(error) = phase::resolve::unread_by_syntax(&core) {
        return Err(error);
    }
    // What must not hold together is one fact of several relations, and a
    // stored rule about syntax says one relation in an `unless`.
    if let Some(several) = core.unless.iter().find(|fact| fact.len() > 1) {
        let relations: Vec<String> = several.iter().map(|one| one.form.to_string()).collect();
        return Err(Error::Unsupported(format!(
            "{written}: {} stand in one `unless` and must not hold together, and an `unless` of \
             a rule about syntax holds one relation: conclude them as one relation with a rule \
             of its own, and leave that out",
            relations.join(" and ")
        )));
    }
    // A formula there is none of is refused as one of any rule is. A rule of
    // a newer release may have one, and is set aside by this.
    for member in core.when.iter().chain(core.unless.iter().flatten()) {
        if let Some((_, name, _)) = phase::formula_parts(&member.form)
            && !CONSTRAINTS.contains(&name)
            && name != "count"
            && engine(name).is_none()
        {
            return Err(Error::unknown_formula(&member.form.to_string(), name));
        }
    }
    // A set pattern whose parts do not say which of them holds a
    // member is refused here, where the rule is written.
    for member in core.when.iter().chain(core.unless.iter().flatten()) {
        let read = form_premise(&member.form).and_then(|(_, value)| held(value));
        if let Some(pattern) = read {
            crate::pattern::parts::check(pattern)
                .map_err(|error| Error::SetPattern(pattern.to_string(), error))?;
        }
        // And a part no form can leave out, marked as one it may.
        if let Some(pattern) =
            read.or_else(|| taken_apart(&member.form).map(|(_, pattern)| pattern))
        {
            crate::pattern::optional::placed(pattern).map_err(Error::Collected)?;
        }
    }
    // What a part written `... PATTERN` collects is written back under
    // `...` in what the rule concludes, and read nowhere else.
    collected::check(
        collected::Over::Syntax,
        core.when.iter().map(|member| &member.form),
        core.unless.iter().flatten().map(|member| &member.form),
        core.assert.iter().map(|member| &member.form),
    )
    .map_err(Error::Collected)?;
    let mut concludes = Vec::new();
    for member in &core.assert {
        let Some((_, relation, _)) = phase::fact_parts(&member.form) else {
            return Err(refusal(&member.form));
        };
        let Some(label) = relation.as_label() else {
            return Err(unsupported(format!(
                "{}: a conclusion whose relation is not written out",
                member.form
            )));
        };
        // Which rule concluded is the driver's to say: no rule concludes
        // it.
        if label == READ {
            return Err(Error::DialogOwned(READ_ATTRIBUTE.to_string()));
        }
        concludes.push(label.to_string());
    }
    // A premise that gathers, and a conclusion that does.
    let folds = core
        .when
        .iter()
        .chain(&core.assert)
        .any(|member| folded(&member.form).is_some());
    // A `concept` comes with the relation it defines as its name, which every
    // rule that concludes the relation would share.
    core.keys.retain(|(key, _)| key != "name");
    let names = names::said(&core)?.unwrap_or_default();
    Ok(Read {
        core,
        name,
        concludes,
        folds,
        names,
    })
}

/// What a `deduce` says of relations: the ones it concludes, the ones
/// its premises read, and whether it is about syntax by what it says
/// alone.
#[derive(Clone, Debug, Default)]
pub(super) struct Said {
    /// The relations it concludes, as written.
    pub(super) concludes: Vec<String>,
    /// The relations its premises read, those under `unless` among
    /// them.
    pub(super) reads: Vec<String>,
    /// Whether it reads or concludes one of the notation's relations of
    /// syntax, `:syntax-…`. A backtick alone does not make it one: it may
    /// be written over data, which the compiler takes or refuses.
    pub(super) syntax: bool,
}

/// What the `deduce` or `concept` `form` says of relations. One the
/// notation's own rules cannot bring to its core form says of none, and a
/// `deduce` that is such a one is about syntax where it holds a backtick.
pub(super) fn said(form: &Syntax, prelude: &phase::Words) -> Said {
    let form = form.bare();
    let mut said = Said::default();
    let core = match Core::read(form) {
        Ok(Some(core)) => Some(core),
        Ok(None) => prelude.steps(form).ok().and_then(|steps| {
            let made = steps.last().map(|step| &step.form).unwrap_or(form);
            Core::read(made).ok().flatten()
        }),
        Err(_) => None,
    };
    let Some(core) = core else {
        said.syntax = form.applies() != Some(WHILE) && quoted(form);
        return said;
    };
    let relation = |member: &phase::Member| {
        phase::fact_parts(&member.form)
            .and_then(|(_, relation, _)| relation.as_label())
            .map(str::to_string)
    };
    said.concludes = core.assert.iter().filter_map(relation).collect();
    said.reads = core
        .when
        .iter()
        .chain(core.unless.iter().flatten())
        .filter_map(relation)
        .collect();
    said.syntax |= said
        .concludes
        .iter()
        .chain(&said.reads)
        .any(|relation| of_syntax(relation) && relation != APPROVED);
    said
}

/// The variable a premise gathers into, `?x` of `(?f :rel (distinct
/// ?x))`, and the word it gathers by; `None` for a premise that gathers
/// nothing.
fn folded(premise: &Syntax) -> Option<(&'static str, Option<&str>)> {
    let (_, _, value) = phase::fact_parts(premise)?;
    let word = FOLDS
        .into_iter()
        .find(|word| value.applies() == Some(*word))?;
    let into = match premise.operand()?.items.get(1)?.operand()?.items.as_slice() {
        [Syntax::Variable(name)] => Some(name.as_str()),
        _ => None,
    };
    Some((word, into))
}

/// A rule about syntax, lowered.
#[derive(Clone, Debug)]
pub struct Lowered {
    /// What its author calls the rule, where they call it anything. No
    /// rule it is lowered to says it.
    pub name: Option<String>,
    /// The relations it concludes, as its author writes them, in the
    /// order written.
    pub relations: Vec<String>,
    /// The words its patterns apply: a form of another word is none of
    /// the rule's.
    pub words: Vec<String>,
    /// What it concludes about a form by the notation's own relations.
    pub concludes: Vec<Conclusion>,
    /// The ordinary rules it is, each a `deduce` the notation checks and
    /// compiles as any rule.
    pub rules: Vec<Syntax>,
    /// For each of [`Lowered::rules`], the words of the patterns it
    /// reads a form by outside `unless`: it concludes nothing where the
    /// forms asked about apply none of one of them, since a form fits a
    /// pattern of its own word alone.
    pub needs: Vec<Vec<String>>,
    /// The patterns its rules read a form by, each kept as facts of the
    /// forms that fit it.
    pub patterns: Vec<Pattern>,
    /// What it asks of single parts of a form beside its patterns, each
    /// by its word: `keyword` for `(keyword ?k)`.
    pub tests: BTreeMap<String, tested::Test>,
    /// The templates of what it concludes about a form by the
    /// notation's own relations, each filled from what its rule
    /// concludes.
    pub heads: Vec<Head>,
    /// The keys it leaves out of what it asserts where the form gives
    /// nothing for them.
    pub marks: Vec<Mark>,
}

/// A pattern a rule reads a form by, and how the forms that fit it are
/// kept: see the [module](self).
#[derive(Clone, Debug, PartialEq)]
pub struct Pattern {
    /// What names it: the relations its facts are kept under are named
    /// by it. It is of the reference of everything else here, so the
    /// same pattern read the same way by two rules, the same variables
    /// of it read by the rest of each, is kept once.
    pub id: String,
    /// The word it applies.
    pub word: String,
    /// The pattern, as its rule writes it after the backtick.
    pub tree: Syntax,
    /// The pattern a form is matched by: [`Pattern::tree`] with `_` for
    /// each variable nothing reads, where the matcher takes a form by
    /// one exactly as by the other, so that a part nobody reads is not
    /// copied out of the form.
    pub read: Syntax,
    /// The variables whose parts are kept as facts, in the order of
    /// their relations: the ones the rest of the rule reads.
    pub kept: Vec<String>,
    /// What each of [`Pattern::kept`] takes, which says how its part is
    /// kept as a value.
    pub takes: Vec<Takes>,
    /// Whether each way a form fits is kept as an entity of its own,
    /// which the parts are facts of; otherwise they are facts of the
    /// form.
    pub each: bool,
    /// Those of [`Pattern::kept`] the rule reads only member by member:
    /// a run, named once in the pattern and elsewhere only as what a
    /// premise outside `unless` reads a member of,
    /// `(?facts collection-member ?fact)`. The matcher holds its
    /// members already, so each is kept as a fact of its own under the
    /// variable's relation, the list is not kept, and the premise is
    /// lowered to a read of that relation: the engine is asked for no
    /// member of a list.
    ///
    /// Where such a run took no member the rule concludes nothing of
    /// the form, since the premise finds none: nothing at all is kept
    /// of that way. A pattern another rule reads another way is another
    /// pattern.
    pub members: Vec<String>,
}

impl Pattern {
    /// The relation that says a form fits, where no variable is kept
    /// and no way of fitting is told from another.
    pub fn fits(&self) -> String {
        format!("syntax-match/{}", self.id)
    }

    /// The relation each way a form fits is kept under, where each is
    /// an entity of its own.
    pub fn way(&self) -> String {
        format!("syntax-match/{}-way*", self.id)
    }

    /// The relation what the kept variable number `at` took is kept
    /// under.
    pub fn part(&self, at: usize) -> String {
        format!("syntax-match/{}-v{at}*", self.id)
    }

    /// The attribute the facts of the relation `relation` of this are
    /// kept under.
    pub fn attribute(relation: &str) -> String {
        relation
            .trim_end_matches('*')
            .replacen("syntax-match", "syntax.match", 1)
    }

    /// The claims of the relations its facts are kept under.
    pub fn claims(&self) -> Vec<String> {
        let claim = |relation: String, kind: &str| {
            format!(
                "(concept :{} :the {} :as {kind})",
                relation.trim_end_matches('*'),
                Pattern::attribute(&relation)
            )
        };
        let mut claims = Vec::new();
        match (self.each, self.kept.is_empty()) {
            (true, _) => claims.push(claim(self.way(), "entity")),
            (false, true) => claims.push(claim(self.fits(), "boolean")),
            (false, false) => {}
        }
        for at in 0..self.kept.len() {
            claims.push(claim(self.part(at), "any"));
        }
        claims
    }
}

/// The template of a conclusion about a form by one of the notation's
/// own relations, and what fills it: see the [module](self).
#[derive(Clone, Debug, PartialEq)]
pub struct Head {
    /// What names it in what its rule concludes, under `by`.
    pub key: String,
    /// The template, as its rule writes it after the backtick, but
    /// that a set a premise gathers, written where one form stands, is
    /// written as the set of its members, `#{... ?gathered}`.
    pub template: Syntax,
    /// The variables the rule concludes the values of, under `is`, in
    /// that order.
    pub concluded: Vec<String>,
    /// How the value concluded for each of [`Head::concluded`] is read.
    pub reads: Vec<Reads>,
    /// The variables the template writes as the entries a struct does
    /// not name, `{... ?rest}`.
    pub rows: Vec<String>,
    /// The variables that are parts a pattern took, each with its
    /// pattern: they are read from the form again and never concluded.
    pub carried: Vec<(String, String)>,
    /// The patterns of [`Head::carried`] whose way of fitting the rule
    /// concludes, under `of`, in that order.
    pub ways: Vec<String>,
    /// The variables that may hold nothing: the key `(option ?name)` is
    /// written under is left out where its variable does.
    pub nothing: BTreeSet<String>,
}

/// A name of the reference of `said`, after `letter`: twelve digits.
fn named_by(letter: char, said: String) -> String {
    let reference = Value::String(said).reference();
    let digits: String = reference.as_bytes()[..6]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{letter}{digits}")
}

impl Lowered {
    /// The rules it is, as text.
    pub fn text(&self) -> String {
        self.rules
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// The rule about syntax `form` is, lowered on its own: a relation it
/// reads is taken to be concluded by no rule that gathers.
pub fn lower(form: &Syntax) -> Result<Lowered, Error> {
    #[cfg(feature = "repository")]
    if super::record::on() {
        super::record::note(&form.to_string(), &[]);
    }
    let read = read(form, &phase::Words::new())?;
    lowered(
        &read,
        &Survey::of(std::slice::from_ref(&read), Kept::default()),
    )
}

/// [`lower`], for the way `eval` evaluates rules.
pub fn lower_by(form: &Syntax, eval: super::Eval) -> Result<Lowered, Error> {
    let read = read(form, &phase::Words::new())?;
    let survey = Survey::of(std::slice::from_ref(&read), Kept::default());
    match eval {
        super::Eval::Inverted => lowered(&read, &survey),
        super::Eval::Engine => whole::lowered(&read, &survey),
    }
}

/// `rule` lowered, among the rules `survey` read.
pub(super) fn lowered(rule: &Read, survey: &Survey) -> Result<Lowered, Error> {
    let mut words = Vec::new();
    let mut concludes = Vec::new();
    let mut rules = Vec::new();
    let mut needs = Vec::new();
    let mut patterns = Vec::new();
    let mut heads = Vec::new();
    let (core, tests) = tested::tested(&rule.core, survey)?;
    {
        let core = matched_members(&core);
        let mut lowering = Lowering::of(&core);
        let made = lowering.rule(&core, survey)?;
        patterns.append(&mut lowering.patterns);
        heads.append(&mut lowering.heads);
        for word in lowering.words {
            if !words.contains(&word) {
                words.push(word);
            }
        }
        for conclusion in lowering.concludes {
            if !concludes.contains(&conclusion) {
                concludes.push(conclusion);
            }
        }
        for (made, needed) in made {
            rules.push(made);
            needs.push(needed);
        }
    }
    Ok(Lowered {
        name: rule.name.clone(),
        relations: rule.concludes.clone(),
        words,
        concludes,
        rules,
        needs,
        patterns,
        heads,
        tests,
        marks: rule.marks(),
    })
}

/// The variable and the pattern of a premise that takes a value apart
/// by a pattern written after a backtick: `` (?member = `(assert ?fact)) ``.
pub(super) fn taken_apart(premise: &Syntax) -> Option<(&str, &Syntax)> {
    match phase::formula_parts(premise)? {
        (Syntax::Variable(name), "=", written) => Some((name.as_str(), held(written)?)),
        _ => None,
    }
}

/// `rule` with each member it reads one at a time by a pattern read by
/// the matcher instead of the engine.
///
/// A rule asks for a row a member by taking the members as one value,
/// reading each, and taking it apart:
///
/// ```text
/// (?f :syntax-form `(app/do {:effect #{... ?effects}}))
/// (?effects collection-member ?effect)
/// (?effect = `(assert ?fact))
/// ```
///
/// Where nothing else names `?effects` or `?effect`, the set says no
/// other part that takes several, and the pattern names one variable
/// once, the three say what a run of the pattern kept member by member
/// says ([`Pattern::members`]): the members that fit are told by the
/// matcher where the form is read, each is kept as a fact, and the
/// engine reads the fact. The rule concludes the same, and nothing is
/// asked of the engine about a member that does not fit.
fn matched_members(rule: &Core) -> Core {
    let mut core = rule.clone();
    let uses = |core: &Core, name: &str| {
        let mut named = Vec::new();
        for member in core
            .when
            .iter()
            .chain(core.unless.iter().flatten())
            .chain(&core.assert)
        {
            member.form.mentioned(&mut named);
        }
        named.iter().filter(|other| *other == name).count()
    };
    let mut at = 0;
    while at < core.when.len() {
        let folded = (|| {
            let (member, shape) = taken_apart(&core.when[at].form)?;
            let mut named = Vec::new();
            shape.mentioned(&mut named);
            let [taken] = named.as_slice() else {
                return None;
            };
            // A pattern that takes several of a member, or lets it leave
            // a key out, is no part under `...`: the engine reads it.
            if matches!(shape, Syntax::Variable(_))
                || uses(&core, member) != 2
                || takes_several_or_none(shape)
            {
                return None;
            }
            let (read, set) =
                core.when.iter().enumerate().find_map(
                    |(read, premise)| match phase::formula_parts(&premise.form)? {
                        (Syntax::Variable(set), MEMBER, Syntax::Variable(out)) if out == member => {
                            Some((read, set.clone()))
                        }
                        _ => None,
                    },
                )?;
            if uses(&core, &set) != 2 || set == *taken {
                return None;
            }
            // The run takes what fits the pattern, under the name that
            // took every member, and the others are let be.
            let run = rest(crate::pattern::replaced(
                shape,
                &BTreeMap::from([(taken.clone(), Syntax::Variable(set.clone()))]),
            ));
            let reads = phase::apply_parts(
                Syntax::Variable(set.clone()),
                MEMBER,
                Syntax::Variable(taken.clone()),
            );
            Some((read, set, run, reads))
        })();
        let Some((read, set, run, reads)) = folded else {
            at += 1;
            continue;
        };
        let placed = core.when.iter_mut().any(|premise| {
            form_premise(&premise.form).is_some() && member_run(&mut premise.form, &set, &run)
        });
        if !placed {
            at += 1;
            continue;
        }
        core.when[read].form = reads;
        core.when.remove(at);
    }
    core
}

/// Whether `pattern` holds `...` or a key or a last part that may be left
/// out, `(option …)`, at any depth.
fn takes_several_or_none(pattern: &Syntax) -> bool {
    let key = |held: &Syntax| phase::under_key(held).0 || takes_several_or_none(held);
    if rest_of(pattern).is_some() {
        return true;
    }
    match pattern {
        Syntax::Tuple(items) => {
            optional_last(items).is_some() || items.iter().any(takes_several_or_none)
        }
        Syntax::Map(entries) => entries.iter().any(|(name, held)| {
            matches!(name, Syntax::Reference(name) if name == REST) || key(held)
        }),
        Syntax::Application(operator, operand) => {
            takes_several_or_none(operator)
                || (phase::quoted_option(pattern).is_none()
                    && optional_last(&operand.items).is_some())
                || operand.items.iter().any(takes_several_or_none)
                || operand.terms.values().any(key)
        }
        _ => false,
    }
}

/// Put `run` and `...` in the place of `... ?set` in the set of `node`
/// that says it beside members written out alone. `false`, and nothing
/// changed, where no set of `node` says so.
fn member_run(node: &mut Syntax, set: &str, run: &Syntax) -> bool {
    let takes =
        |member: &Syntax| matches!(rest_of(member), Some(Syntax::Variable(name)) if name == set);
    match node {
        Syntax::Map(entries) if crate::select::is_set(&Syntax::Map(entries.clone())) => {
            let Some(at) = entries.iter().position(|(_, member)| takes(member)) else {
                return entries
                    .iter_mut()
                    .any(|(_, member)| member_run(member, set, run));
            };
            let alone = entries.iter().enumerate().all(|(other, (_, member))| {
                other == at || (rest_of(member).is_none() && fixed(member, false))
            });
            if !alone {
                return false;
            }
            entries[at].1 = run.clone();
            entries.push((Syntax::Reference(String::new()), rest(Syntax::Blank)));
            true
        }
        Syntax::Map(entries) => entries
            .iter_mut()
            .any(|(_, value)| member_run(value, set, run)),
        Syntax::Tuple(items) => items.iter_mut().any(|item| member_run(item, set, run)),
        Syntax::Application(operator, operand) => {
            member_run(operator, set, run)
                || operand
                    .items
                    .iter_mut()
                    .chain(operand.terms.values_mut())
                    .any(|item| member_run(item, set, run))
        }
        _ => false,
    }
}

/// Whether `premise` reads a member of what the variable `name` holds:
/// `(?name collection-member anything)`.
fn reads_member_of(premise: &Syntax, name: &str) -> bool {
    let Syntax::Application(input, operand) = premise else {
        return false;
    };
    matches!(&**input, Syntax::Variable(held) if held == name)
        && operand.terms.is_empty()
        && matches!(
            operand.items.as_slice(),
            [Syntax::Reference(word), _] if word == MEMBER
        )
}

/// The pattern a premise reads a form by, `(?f :syntax-form `pattern)`,
/// with the form's variable.
fn form_premise(premise: &Syntax) -> Option<(&Syntax, &Syntax)> {
    let (subject, relation, _) = phase::fact_parts(premise)?;
    if relation.as_label() != Some(FORM) {
        return None;
    }
    Some((subject?, premise.operand()?.items.get(1)?))
}

/// The lowering of one rule: the names it has given, what each variable
/// holds, and the premises its patterns add.
struct Lowering {
    /// Every variable the rule names, and each one given here.
    taken: BTreeSet<String>,
    /// How often the rule names each variable.
    uses: BTreeMap<String, usize>,
    /// How often the templates of its conclusions name each variable.
    templated: BTreeMap<String, usize>,
    /// How often the templates of what it concludes by the notation's
    /// own relations name each variable: those are filled outside the
    /// engine.
    filled: BTreeMap<String, usize>,
    /// The forms those conclusions are about, for each variable their
    /// templates name.
    filled_about: BTreeMap<String, Vec<Syntax>>,
    /// The variables that are parts a pattern took and that only such
    /// templates name beside it, each with its pattern.
    carried: BTreeMap<String, String>,
    /// The variable that holds the way a form fits, for each pattern
    /// that keeps one.
    ways: BTreeMap<String, Syntax>,
    /// The runs kept member by member ([`Pattern::members`]): for each
    /// variable, what its members are facts of and the relation they
    /// are kept under.
    members: BTreeMap<String, (Syntax, String)>,
    /// The variables that hold nothing where a form leaves out the key
    /// that binds them.
    nothing: BTreeSet<String>,
    patterns: Vec<Pattern>,
    heads: Vec<Head>,
    holds: BTreeMap<String, Holds>,
    words: Vec<String>,
    concludes: Vec<Conclusion>,
}

impl Lowering {
    fn of(rule: &Core) -> Lowering {
        let mut named = Vec::new();
        for member in rule
            .when
            .iter()
            .chain(rule.unless.iter().flatten())
            .chain(&rule.assert)
        {
            member.form.mentioned(&mut named);
        }
        let mut uses: BTreeMap<String, usize> = BTreeMap::new();
        for name in &named {
            *uses.entry(name.clone()).or_default() += 1;
        }
        let mut templated: BTreeMap<String, usize> = BTreeMap::new();
        let mut filled: BTreeMap<String, usize> = BTreeMap::new();
        let mut filled_about: BTreeMap<String, Vec<Syntax>> = BTreeMap::new();
        for member in &rule.assert {
            let mut inside = Vec::new();
            if let Some(template) = member
                .form
                .operand()
                .and_then(|operand| operand.items.get(1))
                .and_then(held)
            {
                template.mentioned(&mut inside);
            }
            let about = phase::fact_parts(&member.form).and_then(|(subject, relation, _)| {
                relation
                    .as_label()
                    .is_some_and(|label| Conclusion::of(label).is_some())
                    .then(|| subject.cloned())
            });
            for name in inside {
                if let Some(about) = &about {
                    *filled.entry(name.clone()).or_default() += 1;
                    filled_about
                        .entry(name.clone())
                        .or_default()
                        .extend(about.clone());
                }
                *templated.entry(name).or_default() += 1;
            }
        }
        Lowering {
            taken: named.into_iter().collect(),
            uses,
            templated,
            filled,
            filled_about,
            carried: BTreeMap::new(),
            ways: BTreeMap::new(),
            members: BTreeMap::new(),
            nothing: BTreeSet::new(),
            patterns: Vec::new(),
            heads: Vec::new(),
            holds: BTreeMap::new(),
            words: Vec::new(),
            concludes: Vec::new(),
        }
    }

    /// A variable the rule does not name, called after `what` it holds.
    fn fresh(&mut self, what: &str) -> Syntax {
        let mut at = 1;
        loop {
            let name = format!("{what}{at}");
            if self.taken.insert(name.clone()) {
                return Syntax::Variable(name);
            }
            at += 1;
        }
    }

    /// Note that the variable `name` of a pattern takes `takes` at
    /// `at`. One that takes one form in one place and several in another
    /// fits no form, since the matcher binds a name to one thing.
    fn take(&mut self, name: &str, takes: Takes, at: &Syntax) -> Result<(), Error> {
        let both = match (self.holds.get(name), takes) {
            (None | Some(Reads::Gathered | Reads::Other), takes) => takes,
            (Some(Reads::Part(before)), takes) if *before == takes => takes,
            (Some(Reads::Part(Takes::Set)), _) | (Some(Reads::Part(_)), Takes::Set) => {
                return Err(Error::Refused(format!(
                    "{at}: ?{name} takes the members of a set in one place of a pattern and \
                     another thing in another, and a variable is one thing wherever it stands: \
                     give the two different names"
                )));
            }
            (Some(Reads::Part(Takes::One)), _) | (Some(Reads::Part(_)), Takes::One) => {
                return Err(Error::Refused(format!(
                    "{at}: ?{name} takes one form in one place of a pattern and the parts not \
                     named in another, and a variable is one thing wherever it stands: no form \
                     fits the pattern"
                )));
            }
            (Some(Reads::Part(_)), _) => {
                return Err(Error::Refused(format!(
                    "{at}: ?{name} takes the entries of a struct in one place of a pattern and \
                     the parts not named in another, and a variable is one thing wherever it \
                     stands: give the two different names"
                )));
            }
        };
        self.holds.insert(name.to_string(), Reads::Part(both));
        Ok(())
    }

    /// Where `premise` reads a member of a run kept member by member
    /// ([`Pattern::members`]): what the members are facts of, the
    /// relation they are kept under, and what the premise reads the
    /// member as.
    fn member_kept(&self, premise: &Syntax) -> Option<(Syntax, String, Syntax)> {
        let Syntax::Application(input, operand) = premise else {
            return None;
        };
        let Syntax::Variable(name) = &**input else {
            return None;
        };
        let (holder, relation) = self.members.get(name)?;
        if !reads_member_of(premise, name) {
            return None;
        }
        Some((
            holder.clone(),
            relation.clone(),
            operand.items.get(1)?.clone(),
        ))
    }

    /// The ordinary rules the rule `rule` is, one a conclusion, each
    /// with the words of the patterns it reads a form by outside
    /// `unless` ([`Lowered::needs`]).
    fn rule(&mut self, rule: &Core, survey: &Survey) -> Result<Vec<(Syntax, Vec<String>)>, Error> {
        let mut premises = Vec::new();
        let mut needed: Vec<String> = Vec::new();
        let folds = rule
            .when
            .iter()
            .any(|member| folded(&member.form).is_some());
        // Those that hold nothing where the form leaves their key out.
        let nothing = collected::may_be_nothing(rule.when.iter().map(|member| &member.form));
        self.nothing.clone_from(&nothing);
        // The patterns first: they say what each variable holds.
        for member in &rule.when {
            let Some((subject, value)) = form_premise(&member.form) else {
                continue;
            };
            if !matches!(subject, Syntax::Variable(_)) {
                return Err(unsupported(format!(
                    "{}: a form read that is not named by a variable",
                    member.form
                )));
            }
            let pattern = match held(value) {
                Some(pattern) => pattern,
                None => {
                    return Err(Error::Refused(format!(
                        "{} reads the form {value}, and a pattern is syntax, written after a \
                         backtick: `(?f :syntax-form `(app/greet ?who ?text))`",
                        member.form
                    )));
                }
            };
            let (Syntax::Application(..), Some(word)) = (pattern, pattern.applies()) else {
                return Err(unsupported(format!(
                    "{pattern}: a pattern that does not apply a word (a rule reads the forms \
                     of its word alone)"
                )));
            };
            if !self.words.iter().any(|known| known == word) {
                self.words.push(word.to_string());
            }
            if !needed.iter().any(|known| known == word) {
                needed.push(word.to_string());
            }
            // The form is read by the pattern outside the engine, by
            // the notation's matcher, and the rule reads what is kept
            // of that. The pattern is walked here for what each of its
            // variables takes, and for what the matcher fits no form by.
            self.surveyed(pattern, false)?;
            let mut inside = Vec::new();
            pattern.mentioned(&mut inside);
            let mut kept: Vec<String> = Vec::new();
            let mut carried: Vec<String> = Vec::new();
            for name in &inside {
                if kept.contains(name) || carried.contains(name) {
                    continue;
                }
                let here = inside.iter().filter(|other| *other == name).count();
                let filled = self.filled.get(name).copied().unwrap_or(0);
                // A part is read again from the form a conclusion is
                // about, so one a conclusion about another form names
                // is kept.
                let elsewhere = self
                    .filled_about
                    .get(name)
                    .is_some_and(|about| about.iter().any(|about| about != subject));
                if elsewhere || self.uses.get(name).copied().unwrap_or(0) > here + filled {
                    kept.push(name.clone());
                }
                // What fills a template says of a variable that may hold
                // nothing that it does, which no fact does.
                let marked = nothing.contains(name) && !elsewhere && filled > 0;
                if marked || (!kept.contains(name) && filled > 0) {
                    carried.push(name.clone());
                }
            }
            // A form fits a pattern in one way or in none, so no way is
            // told from another. The way is kept where a part of it may
            // be nothing: no fact says such a part, and the way still
            // says that the form fits.
            let each = kept.iter().any(|name| nothing.contains(name));
            let takes = kept
                .iter()
                .map(|name| match self.holds.get(name) {
                    Some(Reads::Part(takes)) => Ok(*takes),
                    _ => Err(Error::Read(format!(
                        "{pattern}: nothing says what ?{name} takes"
                    ))),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let read = unread(pattern, &|name| {
                !kept.iter().chain(&carried).any(|held| held == name)
                    && inside.iter().filter(|other| *other == name).count() == 1
            });
            // A run the rule names once here and otherwise only as what
            // a premise reads a member of.
            let members: Vec<String> = kept
                .iter()
                .zip(&takes)
                .filter(|(name, takes)| {
                    let here = inside.iter().filter(|other| other == name).count();
                    let read = rule
                        .when
                        .iter()
                        .filter(|member| reads_member_of(&member.form, name))
                        .count();
                    matches!(takes, Takes::Many | Takes::Set)
                        && here == 1
                        && read > 0
                        && self.uses.get(*name).copied().unwrap_or(0) == here + read
                })
                .map(|(name, _)| name.clone())
                .collect();
            let said = Pattern {
                id: named_by(
                    'p',
                    match members.is_empty() {
                        true => format!("{pattern}\n{read}\n{kept:?}\n{each}"),
                        false => {
                            format!("{pattern}\n{read}\n{kept:?}\n{each}\n{members:?}")
                        }
                    },
                ),
                word: word.to_string(),
                tree: pattern.clone(),
                read,
                kept,
                takes,
                each,
                members,
            };
            let mut reads = Vec::new();
            let holder = match said.each {
                true => {
                    let way = self.fresh("way");
                    reads.push(fact(subject, &said.way(), way.clone()));
                    self.ways.insert(said.id.clone(), way.clone());
                    way
                }
                false => subject.clone(),
            };
            if !said.each && said.kept.is_empty() {
                reads.push(fact(
                    subject,
                    &said.fits(),
                    Syntax::Constant(Value::Boolean(true)),
                ));
            }
            for (at, name) in said.kept.iter().enumerate() {
                // A run read member by member is read where the premise
                // that reads a member stands.
                if said.members.contains(name) {
                    self.members
                        .insert(name.clone(), (holder.clone(), said.part(at)));
                    continue;
                }
                let part = Syntax::Variable(name.clone());
                let part = match nothing.contains(name) {
                    true => phase::apply("option", vec![part]),
                    false => part,
                };
                reads.push(fact(&holder, &said.part(at), part));
            }
            premises.extend(reads.iter().map(given));
            for name in carried {
                self.carried.insert(name, said.id.clone());
            }
            self.patterns.push(said);
        }
        // Then the premises that are no pattern, as written.
        let mut apart: Option<whole::Apart> = None;
        for member in &rule.when {
            if form_premise(&member.form).is_some() {
                continue;
            }
            // A value taken apart by a pattern after a backtick: the
            // engine takes it apart, by the pattern over the value a
            // form is kept as.
            if let Some((name, pattern)) = taken_apart(&member.form) {
                let (by, added) = apart
                    .get_or_insert_with(|| whole::Apart::of(rule))
                    .by(pattern)?;
                premises.push(phase::apply_parts(
                    Syntax::Variable(name.to_string()),
                    "=",
                    by,
                ));
                premises.extend(added);
                continue;
            }
            self.premise(&member.form)?;
            // A member of a run kept member by member is a fact of the
            // form.
            if let Some((holder, relation, member)) = self.member_kept(&member.form) {
                premises.push(given(&fact(&holder, &relation, member)));
                continue;
            }
            // The relation a premise reads, where it is a fact, and
            // whether a rule that gathers concludes it.
            let read = phase::fact_parts(&member.form).and_then(|(_, relation, value)| {
                relation.as_label().map(|label| (label.to_string(), value))
            });
            let gathered = read
                .as_ref()
                .is_some_and(|(relation, _)| survey.gathers(relation));
            let unplaced = phase::applied_layer(&member.form).is_none();
            match (folded(&member.form), &read) {
                (Some((word, into)), _) => {
                    if let Some(into) = into {
                        self.holds.entry(into.to_string()).or_insert(match word {
                            "distinct" => Reads::Gathered,
                            _ => Reads::Other,
                        });
                    }
                    if gathered {
                        return Err(unsupported(format!(
                            "{}: gathering the values of a relation that a rule which gathers \
                             concludes",
                            member.form
                        )));
                    }
                    premises.push(survey.placed(&member.form, folds));
                }
                // What a rule that gathers concludes is read with the
                // value whole.
                (None, Some((_, value))) if gathered && unplaced => {
                    if !matches!(
                        value,
                        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_)
                    ) {
                        return Err(unsupported(format!(
                            "{}: taking apart the value of a relation that a rule which gathers \
                             concludes",
                            member.form
                        )));
                    }
                    premises.push(survey.placed(&member.form, folds));
                }
                (None, Some(_)) => premises.push(survey.placed(&member.form, folds)),
                _ => premises.push(member.form.clone()),
            }
        }
        for name in rule.when.iter().flat_map(|member| {
            let mut named = Vec::new();
            if form_premise(&member.form).is_none() {
                member.form.mentioned(&mut named);
            }
            named
        }) {
            self.holds.entry(name).or_insert(Holds::Other);
        }
        // What must not hold. A form read under `unless` is a shape
        // the rule leaves to another: a rule of its own says which forms
        // fit the pattern, and this rule takes none of them.
        let mut fitting = Vec::new();
        for member in rule.unless.iter().flatten() {
            let negated = match form_premise(&member.form) {
                Some((subject, value)) => {
                    let fits = self.fits(&member.form, subject, value)?;
                    let helper = Core {
                        when: vec![phase::Member::at(member.form.clone(), Vec::new())],
                        assert: vec![phase::Member::at(fits.clone(), Vec::new())],
                        ..Core::new(Kind::Deduce)
                    };
                    let mut shape = Lowering::of(&helper);
                    fitting.extend(shape.rule(&helper, survey)?);
                    self.patterns.append(&mut shape.patterns);
                    survey.placed(&fits, folds)
                }
                None => self.negated(&member.form, survey, folds)?,
            };
            premises.push(phase::apply("unless", vec![negated]));
        }
        let mut rules = Vec::new();
        for member in &rule.assert {
            let head = self.conclusion(&member.form)?;
            let mut items = vec![head];
            items.extend(premises.iter().cloned());
            rules.push((phase::apply(Kind::Deduce.word(), items), needed.clone()));
        }
        rules.extend(fitting);
        Ok(rules)
    }

    /// The fact that the form `subject` fits the pattern `value` holds,
    /// which `premise` reads under `unless`: `(?f :syntax-rule/fits*
    /// "pattern")`. The pattern says a shape of the form alone, so a
    /// variable of it is its own: one the rule names elsewhere would
    /// join the shape to the rest of the rule, which one fact about the
    /// form does not say.
    fn fits(&self, premise: &Syntax, subject: &Syntax, value: &Syntax) -> Result<Syntax, Error> {
        if !matches!(subject, Syntax::Variable(_)) {
            return Err(unsupported(format!(
                "{premise}: a form read that is not named by a variable"
            )));
        }
        let Some(pattern) = held(value) else {
            return Err(Error::Refused(format!(
                "{premise} reads the form {value}, and a pattern is syntax, written after a \
                 backtick: `(unless (?f :syntax-form `(app/greet :world)))`"
            )));
        };
        let mut inside = Vec::new();
        pattern.mentioned(&mut inside);
        for name in &inside {
            let here = inside.iter().filter(|other| *other == name).count();
            if self.uses.get(name).copied().unwrap_or(0) > here {
                return Err(unsupported(format!(
                    "{premise}: ?{name}, a variable of a pattern under `unless` that the rule \
                     names elsewhere (the pattern says a shape of the form alone)"
                )));
            }
        }
        Ok(fact(
            subject,
            FITS,
            Syntax::Constant(Value::String(pattern.to_string())),
        ))
    }

    /// Check a premise that is no pattern: it holds no syntax, and reads
    /// nothing a rule about syntax concludes about a form.
    fn premise(&mut self, premise: &Syntax) -> Result<(), Error> {
        if quoted(premise) {
            return Err(unsupported(format!(
                "{premise}: a backtick in a premise that does not read a form by `:{FORM}`"
            )));
        }
        Ok(())
    }

    /// A premise that must not hold, as it is lowered.
    fn negated(&mut self, premise: &Syntax, survey: &Survey, folds: bool) -> Result<Syntax, Error> {
        self.premise(premise)?;
        let reads = phase::fact_parts(premise)
            .and_then(|(_, relation, _)| relation.as_label().map(str::to_string));
        let gathered = reads
            .as_ref()
            .is_some_and(|relation| survey.gathers(relation));
        if gathered {
            return Err(unsupported(format!(
                "{premise}: `unless` of a relation that a rule which gathers concludes"
            )));
        }
        Ok(match reads {
            Some(_) => survey.placed(premise, folds),
            None => premise.clone(),
        })
    }

    /// A conclusion as it is lowered: a template of a relation of the
    /// author's own is the value it builds, and what is concluded by one
    /// of the notation's own relations is what fills its template, or
    /// the value written where it has none. Nothing of it says which
    /// rule concludes it.
    fn conclusion(&mut self, conclusion: &Syntax) -> Result<Syntax, Error> {
        let Some((Some(subject), relation, _)) = phase::fact_parts(conclusion) else {
            return Err(unsupported(format!(
                "{conclusion}: a conclusion that is no fact of a form"
            )));
        };
        let label = relation.as_label().unwrap_or_default();
        let written = conclusion
            .operand()
            .and_then(|operand| operand.items.get(1))
            .expect("a fact has a value");
        let template = held(written);
        if template.is_none() && quoted(written) {
            return Err(unsupported(format!(
                "{conclusion}: a backtick inside a value (a template is the whole value)"
            )));
        }
        let Some(conclusion) = Conclusion::of(label) else {
            // A relation of the author's own is read by other rules, so
            // its value is built by the engine.
            let value = match template {
                Some(template) => self.template(template)?,
                None => written.clone(),
            };
            return Ok(fact(subject, label, value));
        };
        if !self.concludes.contains(&conclusion) {
            self.concludes.push(conclusion);
        }
        let Some(template) = template else {
            conclusion.written_as_syntax(label, written)?;
            return Ok(fact(
                subject,
                conclusion.concluded(),
                record(vec![("is", written.clone())], None),
            ));
        };
        // A template is filled outside the engine, by the notation's
        // own filling: the rule concludes what fills it.
        let mut rows = Vec::new();
        self.filled(template, false, &mut rows)?;
        let mut inside = Vec::new();
        template.mentioned(&mut inside);
        // Whether it holds something is read from the form again, which is
        // the form the conclusion is about.
        if let Some(name) = inside
            .iter()
            .find(|name| self.nothing.contains(*name) && !self.carried.contains_key(*name))
        {
            return Err(unsupported(format!(
                "{template}: `(option ?{name})`, where ?{name} is a part of another form than \
                 the one the conclusion is about"
            )));
        }
        let mut head = Head {
            key: String::new(),
            template: as_sets(template, &|name| {
                self.holds.get(name) == Some(&Reads::Gathered)
            }),
            concluded: Vec::new(),
            reads: Vec::new(),
            rows,
            carried: Vec::new(),
            ways: Vec::new(),
            nothing: inside
                .iter()
                .filter(|name| self.nothing.contains(*name))
                .cloned()
                .collect(),
        };
        for name in inside {
            if let Some(pattern) = self.carried.get(&name) {
                if !head.carried.iter().any(|(held, _)| *held == name) {
                    head.carried.push((name, pattern.clone()));
                }
                if self.ways.contains_key(pattern) && !head.ways.contains(pattern) {
                    head.ways.push(pattern.clone());
                }
            } else if let Some(reads) = self.holds.get(&name)
                && !head.concluded.contains(&name)
            {
                head.concluded.push(name);
                head.reads.push(*reads);
            }
        }
        head.key = named_by(
            'h',
            format!(
                "{template}\n{:?}\n{:?}\n{:?}",
                head.concluded, head.carried, head.ways
            ),
        );
        let mut fields = vec![
            ("by", Syntax::Constant(Value::String(head.key.clone()))),
            (
                "is",
                Syntax::Tuple(
                    head.concluded
                        .iter()
                        .map(|name| Syntax::Variable(name.clone()))
                        .collect(),
                ),
            ),
        ];
        if !head.ways.is_empty() {
            fields.push((
                "of",
                Syntax::Tuple(
                    head.ways
                        .iter()
                        .map(|pattern| self.ways[pattern].clone())
                        .collect(),
                ),
            ));
        }
        self.heads.push(head);
        Ok(fact(subject, conclusion.concluded(), record(fields, None)))
    }

    /// Walk the pattern `node` for what each of its variables takes, as
    /// the notation's matcher binds it ([`crate::pattern::matches_in`]):
    /// `repeated` where `node` is written after `...`, to match each
    /// part not named. What the matcher fits no form by, or lets be
    /// without matching it, is refused here, naming it.
    fn surveyed(&mut self, node: &Syntax, repeated: bool) -> Result<(), Error> {
        match node {
            // Taken off the document's forms before a rule is read.
            Syntax::Said(_, said) => Err(misplaced(said)),
            Syntax::Variable(name) => {
                let takes = match repeated {
                    true => Takes::Many,
                    false => Takes::One,
                };
                self.take(name, takes, node)
            }
            Syntax::Blank | Syntax::Reference(_) | Syntax::Constant(_) => Ok(()),
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) {
                    return Err(Error::Refused(format!(
                        "{node}: a backtick inside a pattern, which is itself syntax after a \
                         backtick"
                    )));
                }
                self.surveyed(operator, repeated)?;
                let items: Vec<&Syntax> = operand.items.iter().collect();
                self.surveyed_run(&items, repeated, Among::List, node)?;
                operand
                    .terms
                    .values()
                    .try_for_each(|term| self.surveyed(term, repeated))
            }
            Syntax::Tuple(items) => {
                let items: Vec<&Syntax> = items.iter().collect();
                self.surveyed_run(&items, repeated, Among::List, node)
            }
            Syntax::Map(entries) if crate::select::is_set(node) => {
                let members: Vec<&Syntax> = entries.iter().map(|(_, member)| member).collect();
                self.surveyed_run(&members, repeated, Among::Set, node)
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    if !dots(key) {
                        self.surveyed(key, repeated)?;
                        self.surveyed(value, repeated)?;
                        continue;
                    }
                    match value {
                        Syntax::Variable(_) if repeated => return Err(nested(node)),
                        Syntax::Variable(name) => self.take(name, Takes::Row, node)?,
                        Syntax::Blank => {}
                        other => {
                            return Err(Error::Refused(format!(
                                "{node}: `... {other}` among the entries of a struct in a \
                                 pattern. The matcher lets the entries a struct does not name \
                                 be, so nothing would be matched by {other}: write `... _`, or \
                                 `... ?rest` to take them"
                            )));
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// [`surveyed`](Self::surveyed), of a run of parts: those of a list,
    /// the members of a set, or the parts of a call.
    fn surveyed_run(
        &mut self,
        parts: &[&Syntax],
        repeated: bool,
        of_what: Among,
        of: &Syntax,
    ) -> Result<(), Error> {
        for part in parts {
            let Some(rest) = rest_of(part) else {
                self.surveyed(part, repeated)?;
                continue;
            };
            if repeated {
                return Err(nested(of));
            }
            match rest {
                Syntax::Variable(name) => match of_what {
                    Among::Set => self.take(name, Takes::Set, rest)?,
                    Among::List => self.take(name, Takes::Many, rest)?,
                },
                Syntax::Blank => {}
                other => self.surveyed(other, true)?,
            }
        }
        Ok(())
    }

    /// Check the template `node` of a conclusion the driver fills, by
    /// the notation's own filling ([`crate::pattern::fill_in`]): what
    /// that filling refuses whatever form the rule is used on is refused
    /// here, where the rule is read. `repeated` where `node` is written
    /// after `...`; the variables written as the entries a struct does
    /// not name are noted in `rows`.
    fn filled(&self, node: &Syntax, repeated: bool, rows: &mut Vec<String>) -> Result<(), Error> {
        match node {
            // Taken off the document's forms before a rule is read.
            Syntax::Said(_, said) => Err(misplaced(said)),
            Syntax::Variable(name) => match self.holds.get(name) {
                Some(_) => Ok(()),
                // A variable only the templates name is the expansion's
                // own, new at each use of the rule. One named once joins
                // nothing.
                None if self.templated.get(name).copied().unwrap_or(0) < 2 => {
                    Err(Error::Refused(format!(
                        "the expansion of a rule about syntax names ?{name} once, and no part \
                         of its pattern is ?{name}. A variable that only the expansion names \
                         is new at each use of the rule, and one named once joins nothing: it \
                         is a variable of the pattern misspelt, or a part that `_` says"
                    )))
                }
                None => Ok(()),
            },
            Syntax::Blank | Syntax::Reference(_) | Syntax::Constant(_) => Ok(()),
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) {
                    return Err(Error::Refused(format!(
                        "{node}: a backtick inside a template, which is itself syntax after a \
                         backtick"
                    )));
                }
                self.filled(operator, repeated, rows)?;
                let items: Vec<&Syntax> = operand.items.iter().collect();
                self.filled_run(&items, repeated, node, rows)?;
                operand
                    .terms
                    .values()
                    .try_for_each(|term| self.filled(term, repeated, rows))
            }
            Syntax::Tuple(items) => {
                let items: Vec<&Syntax> = items.iter().collect();
                self.filled_run(&items, repeated, node, rows)
            }
            Syntax::Map(entries) if crate::select::is_set(node) => {
                let members: Vec<&Syntax> = entries.iter().map(|(_, member)| member).collect();
                self.filled_run(&members, repeated, node, rows)
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    if !dots(key) {
                        self.filled(key, repeated, rows)?;
                        self.filled(value, repeated, rows)?;
                        continue;
                    }
                    match value {
                        Syntax::Variable(name) => match self.holds.get(name) {
                            Some(Reads::Part(Takes::Row)) => {}
                            Some(Reads::Other) => rows.push(name.clone()),
                            held => {
                                return Err(Error::Refused(format!(
                                    "{node}: `... ?{name}` among the entries of a struct, where \
                                     ?{name} holds {}. What stands there is the fields a \
                                     pattern took by `... ?rest`, or a run of entries, `... \
                                     {{?key ?value}}`",
                                    holding(held)
                                )));
                            }
                        },
                        // A run of entries, `... {?key ?value}`.
                        Syntax::Map(pair)
                            if !crate::select::is_set(value)
                                && matches!(pair.as_slice(), [(key, _)] if !dots(key)) =>
                        {
                            self.repeat(value, repeated, node, rows)?;
                        }
                        other => {
                            return Err(Error::Refused(format!(
                                "{node}: `... {other}` among the entries of a struct in a \
                                 template. What stands there is the fields a pattern took \
                                 by `... ?rest`, or a run of entries, `... {{?key ?value}}`"
                            )));
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// [`filled`](Self::filled), of a run of parts.
    fn filled_run(
        &self,
        parts: &[&Syntax],
        repeated: bool,
        of: &Syntax,
        rows: &mut Vec<String>,
    ) -> Result<(), Error> {
        for part in parts {
            match rest_of(part) {
                None => self.filled(part, repeated, rows)?,
                // `...` with nothing after it is `... _`.
                Some(Syntax::Blank) => {
                    return Err(Error::Refused(format!(
                        "{of}: `...` with nothing after it in a template repeats nothing"
                    )));
                }
                Some(rest) => self.repeat(rest, repeated, of, rows)?,
            }
        }
        Ok(())
    }

    /// Check `rest`, written after `...` in the template `of`: it is
    /// filled once for each of what its variables took, so one of them
    /// has to hold several parts.
    fn repeat(
        &self,
        rest: &Syntax,
        repeated: bool,
        of: &Syntax,
        rows: &mut Vec<String>,
    ) -> Result<(), Error> {
        if repeated {
            return Err(Error::Refused(format!(
                "{of}: `...` inside a template that is itself written after `...`. A repeat is \
                 filled once for each of what its variables took, and the outer one takes all \
                 of them, so the inner one would repeat nothing"
            )));
        }
        let mut names = Vec::new();
        rest.mentioned(&mut names);
        let several = names.iter().any(|name| {
            matches!(
                self.holds.get(name),
                Some(Reads::Part(Takes::Many | Takes::Set) | Reads::Gathered | Reads::Other)
            )
        });
        if !several {
            return Err(Error::Refused(match rest {
                Syntax::Variable(name) => format!(
                    "{of}: `... ?{name}` where ?{name} holds {}: it repeats nothing",
                    holding(self.holds.get(name))
                ),
                other => format!(
                    "{of}: `... {other}` repeats nothing: no variable in it took several parts"
                ),
            }));
        }
        match rest {
            Syntax::Variable(_) => Ok(()),
            other => self.filled(other, true, rows),
        }
    }

    /// The value the template `node` builds.
    fn template(&mut self, node: &Syntax) -> Result<Syntax, Error> {
        if fixed(node, true) {
            return Ok(quote(node));
        }
        match node {
            // Taken off the document's forms before a rule is read.
            Syntax::Said(_, said) => Err(misplaced(said)),
            Syntax::Variable(name) => match self.holds.get(name) {
                Some(Reads::Part(Takes::One) | Reads::Gathered | Reads::Other) => Ok(node.clone()),
                Some(Reads::Part(_)) => Err(unsupported(format!(
                    "?{name}, which takes the parts a pattern does not name, written where \
                     one form stands"
                ))),
                // A variable only the templates name is the expansion's
                // own, new at each use of the rule: the node says so,
                // and whoever puts the expansion in its place names it
                // apart ([`FRESH`]). One named once joins nothing.
                None if self.templated.get(name).copied().unwrap_or(0) < 2 => {
                    Err(Error::Refused(format!(
                        "the expansion of a rule about syntax names ?{name} once, and no part \
                         of its pattern is ?{name}. A variable that only the expansion names \
                         is new at each use of the rule, and one named once joins nothing: it \
                         is a variable of the pattern misspelt, or a part that `_` says"
                    )))
                }
                None => Ok(kept(
                    "variable",
                    vec![
                        ("name", Syntax::Constant(Value::String(name.clone()))),
                        (FRESH, Syntax::Constant(Value::Boolean(true))),
                    ],
                )),
            },
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) || node.applies() == Some(QUOTE) {
                    return Err(unsupported(format!("{node}: a quote inside a template")));
                }
                let operator = self.template(operator)?;
                let items = self.built(
                    operand.items.iter().collect(),
                    &[Reads::Part(Takes::Many)],
                    node,
                )?;
                Ok(kept(
                    "application",
                    vec![("operator", operator), ("operand", items)],
                ))
            }
            // A set is kept as its entries, each a member. A member is
            // written here as the form it is, and what a premise
            // gathered stands as the members it gathered: reading the
            // value back takes either for the members of the set.
            Syntax::Map(entries) if crate::select::is_set(node) => {
                let parts: Vec<&Syntax> = match crate::select::is_empty_set(node) {
                    true => Vec::new(),
                    false => entries.iter().map(|(_, member)| member).collect(),
                };
                let Run { before, rest, .. } = run(parts).closed(node)?;
                let entries = match (before.is_empty(), rest) {
                    (true, Some(Some(rest))) => self.spliced(
                        rest,
                        &[
                            Reads::Part(Takes::Many),
                            Reads::Part(Takes::Set),
                            Reads::Gathered,
                            Reads::Other,
                        ],
                        node,
                    )?,
                    _ => {
                        let rest = match rest {
                            Some(Some(rest)) => {
                                Some(self.spliced(rest, &[Reads::Part(Takes::Many)], node)?)
                            }
                            Some(None) => {
                                return Err(unsupported(format!(
                                    "{node}: `...` with nothing after it in a template"
                                )));
                            }
                            None => None,
                        };
                        let mut members = Vec::new();
                        for member in before {
                            members.push(self.template(member)?);
                        }
                        list(members, rest)
                    }
                };
                // The node says that it is a set, so that one built
                // with no member reads back as the empty set.
                Ok(kept(
                    "map",
                    vec![
                        ("entries", entries),
                        ("set", Syntax::Constant(Value::Boolean(true))),
                    ],
                ))
            }
            Syntax::Map(entries) => {
                let mut pairs = Vec::new();
                let mut rest = None;
                for (key, value) in entries {
                    if dots(key) {
                        rest = Some(self.spliced(value, &[], node)?);
                        continue;
                    }
                    pairs.push(list(vec![self.template(key)?, self.template(value)?], None));
                }
                Ok(kept("map", vec![("entries", list(pairs, rest))]))
            }
            Syntax::Tuple(items) => {
                let items =
                    self.built(items.iter().collect(), &[Reads::Part(Takes::Many)], node)?;
                Ok(kept("tuple", vec![("items", items)]))
            }
            Syntax::Blank | Syntax::Reference(_) | Syntax::Constant(_) => Ok(quote(node)),
        }
    }

    /// The list of nodes a template's `parts` build, in order, what
    /// follows `...` after them.
    fn built(
        &mut self,
        parts: Vec<&Syntax>,
        holds: &[Holds],
        of: &Syntax,
    ) -> Result<Syntax, Error> {
        let Run { before, rest, .. } = run(parts).closed(of)?;
        let rest = match rest {
            Some(Some(rest)) => Some(self.spliced(rest, holds, of)?),
            Some(None) => {
                return Err(unsupported(format!(
                    "{of}: `...` with nothing after it in a template"
                )));
            }
            None => None,
        };
        let mut items = Vec::new();
        for part in before {
            items.push(self.template(part)?);
        }
        Ok(list(items, rest))
    }

    /// The variable after `...` in a template, where what it holds can
    /// stand there: one of `holds`.
    fn spliced(&mut self, rest: &Syntax, holds: &[Holds], of: &Syntax) -> Result<Syntax, Error> {
        let Syntax::Variable(name) = rest else {
            return Err(unsupported(format!(
                "{of}: `... {rest}`, a template written once for each part,"
            )));
        };
        match self.holds.get(name) {
            Some(held) if holds.contains(held) => Ok(rest.clone()),
            held => Err(unsupported(format!(
                "{of}: `... ?{name}` where ?{name} holds {}, in a template of a relation of the \
                 rule's own, whose value the engine builds,",
                holding(held)
            ))),
        }
    }
}

/// What a run of parts is of, as a pattern says it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Among {
    /// The parts of a call or of a list.
    List,
    /// The members of a set.
    Set,
}

/// What a variable holds, as a refusal says it.
fn holding(held: Option<&Reads>) -> &'static str {
    match held {
        Some(Reads::Part(Takes::One)) => "one form",
        Some(Reads::Part(Takes::Many)) => "the parts of a list or of a call",
        Some(Reads::Part(Takes::Set)) => "the members of a set",
        Some(Reads::Part(Takes::Row)) => "the entries of a struct",
        Some(Reads::Gathered) => "the set a premise gathers",
        Some(Reads::Other) => "what a premise that is no pattern binds",
        None => "nothing, being a variable only a template names",
    }
}

/// The refusal of `...` inside a pattern written after `...`.
fn nested(of: &Syntax) -> Error {
    Error::Refused(format!(
        "{of}: `...` inside a pattern that is itself written after `...`. The matcher takes one \
         form for each variable of a pattern it repeats, so no form fits"
    ))
}

/// The set that says `... ?name`: the members `name` holds.
fn members_of(name: &Syntax) -> Syntax {
    Syntax::Map(vec![(Syntax::Reference(String::new()), rest(name.clone()))])
}

/// Each of `parts`, a run, by `each`, but `... form`, which stands as
/// written.
fn run_by(parts: &[Syntax], each: &dyn Fn(&Syntax) -> Syntax) -> Vec<Syntax> {
    parts
        .iter()
        .map(|part| match rest_of(part) {
            Some(_) => part.clone(),
            None => each(part),
        })
        .collect()
}

/// `template` with each variable `sets` says holds a set written, where
/// it stands as one form, as the set of its members, `#{... ?name}`.
/// After `...` it stands as written: there it is the members.
pub(super) fn as_sets(template: &Syntax, sets: &dyn Fn(&str) -> bool) -> Syntax {
    let each = |part: &Syntax| as_sets(part, sets);
    match template {
        Syntax::Variable(name) if sets(name) => members_of(template),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(as_sets(operator, sets)),
            Parameters {
                items: run_by(&operand.items, &each),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), as_sets(term, sets)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => Syntax::Tuple(run_by(items, &each)),
        Syntax::Map(entries) if crate::select::is_set(template) => {
            let members: Vec<Syntax> = entries.iter().map(|(_, member)| member.clone()).collect();
            Syntax::Map(
                run_by(&members, &each)
                    .into_iter()
                    .map(|member| (Syntax::Reference(String::new()), member))
                    .collect(),
            )
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| match dots(key) {
                    true => (key.clone(), value.clone()),
                    false => (as_sets(key, sets), as_sets(value, sets)),
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

/// `pattern` with `_` for each variable `drop` names, wherever the
/// matcher takes a form by the one exactly as by the other: a variable
/// that stands for one form, and one after `...` among the parts of a
/// call or a list or the members of a set. A key of a map and what
/// follows `...` among a map's entries stand as written: there a
/// variable and `_` are matched differently.
fn unread(pattern: &Syntax, drop: &dyn Fn(&str) -> bool) -> Syntax {
    match pattern {
        Syntax::Variable(name) if drop(name) => Syntax::Blank,
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(unread(operator, drop)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| unread(item, drop))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), unread(term, drop)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| unread(item, drop)).collect())
        }
        Syntax::Map(entries) => {
            let set = crate::select::is_set(pattern);
            Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| match set || !dots(key) {
                        true => (key.clone(), unread(value, drop)),
                        false => (key.clone(), value.clone()),
                    })
                    .collect(),
            )
        }
        other => other.clone(),
    }
}

/// The fact `premise` read where the driver holds what it gives of a form,
/// in [`LAYER`]. A premise that names no layer reads what is committed.
fn given(premise: &Syntax) -> Syntax {
    placed(premise, phase::keyword(LAYER))
}

/// The fact `premise` read in `layer`.
fn placed(premise: &Syntax, layer: Syntax) -> Syntax {
    let mut placed = premise.clone();
    if let Some(operand) = placed.operand_mut() {
        operand.items.push(phase::keyword("in"));
        operand.items.push(layer);
    }
    placed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::syntax_rules::Eval;

    /// Rules that conclude by each relation of the notation's own, with
    /// a premise under `unless`, a relation of the author's own and a run
    /// read member by member.
    const RULES: [&str; 6] = [
        "(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true)))
           (?f :syntax-form `(app/overdue ?t))
           (unless (?f :syntax-form `(app/overdue :never))))",
        "(rule (deduce (?f :syntax-concept* `(concept ?name :the ?the :as text)))
           (?f :syntax-form `(app/text ?name ?the)))",
        "(deduce {:when #{(?f :syntax-form `(app/when ?when ?then))}
                  :assert #{(?f :syntax-induction* `(induce {:when #{?when} :assert #{?then}}))
                            (?f :syntax-deduction* `(deduce {:when #{?when} :assert #{?then}}))}})",
        r#"(rule (deduce (?f :syntax-error* "app/no is refused"))
           (?f :syntax-form `(app/no ?x)))"#,
        r#"(rule (deduce (?f :syntax-warning* "app/old is old"))
           (?f :syntax-form `(app/old ?x)))"#,
        "(rule (deduce (?f :app-do/assert* ?fact))
           (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
           (?effects collection-member ?effect)
           (?effect = `(assert ?fact)))",
    ];

    /// The copy the driver compiles in a rule's place has the premises
    /// of the rule, in their order and with its keys, and differs by what
    /// it concludes alone. Every lowered rule that concludes something
    /// about a form by a relation the driver reads back has a copy, and
    /// a rule that concludes anything else has none.
    #[test]
    fn a_copy_has_the_premises_of_its_rule() -> Result<(), Error> {
        let mut copies = 0;
        for eval in [Eval::Inverted, Eval::Engine] {
            for text in RULES {
                let form = crate::parse(text)?.remove(0);
                let lowered = lower_by(&form, eval)?;
                for rule in &lowered.rules {
                    for relation in [ORIGIN, LATER] {
                        let copy = origin(rule, "marker", eval, relation);
                        assert_eq!(
                            copy.is_some(),
                            concludes(rule),
                            "{eval:?}: {rule}: a copy where it concludes something about a form"
                        );
                        let Some(copy) = copy else {
                            continue;
                        };
                        copies += 1;
                        let (Some(written), Some(copied)) = (rule.operand(), copy.operand()) else {
                            panic!("{eval:?}: {rule} and {copy} are rules");
                        };
                        assert_eq!(copy.applies(), rule.applies(), "{eval:?}: {copy}");
                        assert_eq!(copied.terms, written.terms, "{eval:?}: {copy}");
                        assert_eq!(
                            copied.items.get(1..),
                            written.items.get(1..),
                            "{eval:?}: {copy} has the premises of {rule}"
                        );
                        let head = copied.items.first().map(ToString::to_string);
                        assert!(
                            head.as_ref()
                                .is_some_and(|head| head.contains(&format!(":{relation}"))),
                            "{eval:?}: {copy} concludes :{relation}"
                        );
                    }
                }
            }
        }
        // Five of the rules conclude by a relation the driver reads back,
        // one of them by two.
        assert!(copies >= 2 * 2 * 6, "{copies} copies");
        Ok(())
    }

    /// A name under a namespace the driver keeps for itself is found
    /// wherever it stands in a form, and no other name is.
    #[test]
    fn a_name_of_the_drivers_own_is_found_wherever_it_stands() -> Result<(), Error> {
        for (text, name) in [
            (
                "(rule (deduce (?f :syntax-rule/origin* ?x)) (?f :a/b ?x))",
                Some(":syntax-rule/origin*"),
            ),
            (
                "(rule (deduce (?f :a/b ?x)) (?f :syntax-match/p1-fits* ?x))",
                Some(":syntax-match/p1-fits*"),
            ),
            (
                "(concept :a/b :the syntax.rule/origin :as any)",
                Some("syntax.rule/origin"),
            ),
            (
                "(concept :a/b :the :syntax.rule/origin :as any)",
                Some(":syntax.rule/origin"),
            ),
            (
                "(concept :a/b :as any :the syntax.form/value)",
                Some("syntax.form/value"),
            ),
            (
                "(rule (deduce (?f :a/b `(app/x :syntax-form/value))) (?f :a/c ?x))",
                Some(":syntax-form/value"),
            ),
            (
                r#"(concept :a/b :the "syntax.rule/origin" :as any)"#,
                Some("syntax.rule/origin"),
            ),
            (
                r#"(rule (deduce (?f :a/b {:the "syntax.rule/origin"})) (?f :a/c ?x))"#,
                Some("syntax.rule/origin"),
            ),
            (
                r#"(rule (deduce (?f "syntax-rule/origin*" ?x)) (?f :a/c ?x))"#,
                Some("syntax-rule/origin*"),
            ),
            // What a rule says in words names no relation.
            (
                r#"(rule (deduce (?f :syntax-error* "syntax-rule/ is mine")) (?f :syntax-form `(a/c ?x)))"#,
                None,
            ),
            (
                "(rule (deduce (?f :syntax-expansion* `(a/b ?x))) (?f :syntax-form `(a/c ?x)))",
                None,
            ),
            (
                r#"(rule (deduce (?f :syntax-error* "no syntax-rule/ here")) (?f :syntax-form `(a/c ?x)))"#,
                None,
            ),
        ] {
            let form = crate::parse(text)?.remove(0);
            assert_eq!(owned(&form).as_deref(), name, "{text}");
        }
        Ok(())
    }
}
