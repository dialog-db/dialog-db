//! The warning on a second rule for a name that says one value.
//!
//! Every rule of a name stays in force until it is uninstalled, whoever wrote
//! it and whenever: an app adds a rule to another's without asking it. Under a
//! name with a `*` a read finds what each of them gives. Under one without, it
//! finds one value a subject, and each subject's is chosen by itself: of
//! `(rule (deduce (?team :team/size (count ?p))) …)` written twice, the second
//! time with one condition more, one team may be answered by the first and
//! another by the second. An author who meant to change a rule is told so, with
//! what takes the other out.
//!
//! Nothing is said where no read has to choose: of a name written with a `*` on
//! either side, of rules for two subjects written out, and of rules that give
//! the same written value. Nor of two views, of which a page draws the latest
//! and says so itself (`crate::view::synced`), nor of a rule that is written
//! again as it stands. Nor of a rule that reads the name it concludes beside
//! one that doesn't: it has nothing to start from without the other.

use std::collections::BTreeMap;
#[cfg(feature = "repository")]
use std::collections::BTreeSet;

use dialog_corpus::Entity;

use crate::analyze::Analyzer;
use crate::check::Checked;
use crate::competing::{attribute, meet, name, settled, shown_by};
use crate::diagnostic::Diagnostic;
use crate::phase::core::Kind;
use crate::phase::primitive::{Definition, Fact, Premise};
use crate::syntax::Syntax;
use crate::view::shape::{is_passed, is_view};
use crate::written::Segment;

/// The most rules a warning names: a peer stores as many as it likes.
#[cfg(feature = "repository")]
const NAMED: usize = 8;

/// A fact a rule of a document concludes under a name that says one value.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Ruled {
    /// The form the rule is written as.
    at: usize,
    /// What the rule is installed as.
    pub(crate) rules: Vec<Entity>,
    /// The attribute it concludes.
    pub(crate) the: String,
    fact: Fact,
    /// Whether the rule reads the attribute it concludes.
    recurs: bool,
    /// The name the attribute is read by.
    name: String,
    /// The fact, by that name.
    shown: String,
}

/// The facts `rule` concludes that a read chooses one value of.
fn chosen(rule: &Definition) -> impl Iterator<Item = &Fact> {
    let deduces = rule.kind == Kind::Deduce;
    let facts = rule.assert.iter();
    facts.filter(move |fact| deduces && attribute(fact).is_some())
}

/// Whether `rule` reads the attribute that `fact`, one of its own, is of.
fn recurs(rule: &Definition, fact: &Fact) -> bool {
    rule.when.iter().any(|premise| match premise {
        Premise::Fact(read) => read.the == fact.the,
        _ => false,
    })
}

/// Whether a read may have to choose between what two rules conclude.
fn apart(one: &Fact, other: &Fact) -> bool {
    let same = matches!((&one.is, &other.is),
        (Syntax::Constant(one), Syntax::Constant(other)) if one == other);
    let view = |fact: &Fact| is_view(&fact.is) || is_passed(&fact.is);
    let views = view(one) && view(other);
    attribute(one) == attribute(other) && meet(&one.of, &other.of) && !same && !views
}

impl Ruled {
    /// What is said of it beside the rules `others`, which are in force.
    #[cfg(feature = "repository")]
    fn beside(&self, others: &BTreeSet<&Entity>) -> String {
        let Ruled { name, shown, .. } = self;
        let named = others.iter().take(NAMED);
        let named: Vec<String> = named.map(|rule| format!("`(uninstall {rule})`")).collect();
        let more = match others.len().saturating_sub(NAMED) {
            0 => String::new(),
            more => format!(", and {more} more"),
        };
        let (has, both, of_both, it) = match others.len() {
            1 => ("a rule".to_string(), "both", "both are", "it"),
            many => (
                format!("{many} rules"),
                "all of them",
                "several are",
                "them",
            ),
        };
        format!(
            "`:{name}` already has {has}, and {both} answer now: a subject that {of_both} for gets \
             its value from one of them. To replace {it} with this one, `{shown}`: {}{more}. If \
             they are for different subjects, leave {both}",
            named.join(" ")
        )
    }

    /// What is said of it beside another form of its own document.
    fn with(&self, earlier: &str) -> String {
        let Ruled { name, shown, .. } = self;
        format!(
            "two rules of this text are for `:{name}`, `{earlier}` and `{shown}`, and both \
             answer: a subject that both are for gets its value from one of them. If that is not \
             meant, write one rule. If they are for different subjects, leave both"
        )
    }
}

/// Warn of each rule of the document that concludes what an earlier form of it
/// does. What its rules conclude is kept in [`Checked::ruled`], to be held to
/// the rules the database has: what `analyzer` knows of may be gone from there,
/// and a rule that is stored already is no second one.
pub(crate) fn warn(checked: &mut Checked, trees: &[Syntax], analyzer: &Analyzer) {
    let steps = checked.steps.iter().zip(&checked.step_forms);
    let own: BTreeMap<Entity, usize> = steps
        .filter_map(|(step, at)| match step {
            crate::Step::Deduce(rule) => Some((rule.this(), *at)),
            crate::Step::Shaped(shaped) => Some((shaped.rule()?.this(), *at)),
            _ => None,
        })
        .collect();
    if own.is_empty() {
        return;
    }
    // Each rule by what it is installed as, in the order written.
    let mut here: Vec<(usize, &[Entity], Definition)> = analyzer
        .kept_rules()
        .filter_map(|(rules, tree)| {
            let at = rules.iter().find_map(|rule| own.get(rule))?;
            Some((*at, rules, settled(Definition::read(tree).ok()?)))
        })
        .collect();
    here.sort_by_key(|(at, ..)| *at);
    // Two rules that one form was expanded into are not two that were written.
    let place = |at: usize| checked.written.span(&[Segment::Item(at)]);
    let one_form = |one: usize, other: usize| {
        one == other || place(one).is_some_and(|one| Some(one) == place(other))
    };
    let mut ruled: BTreeMap<String, Vec<Ruled>> = BTreeMap::new();
    let mut said: Vec<(usize, String)> = Vec::new();
    for (at, rules, rule) in &here {
        for fact in chosen(rule) {
            let Some(the) = attribute(fact) else { continue };
            let name = name(analyzer, the);
            let this = Ruled {
                at: *at,
                rules: rules.to_vec(),
                the: the.to_string(),
                fact: fact.clone(),
                recurs: recurs(rule, fact),
                shown: shown_by(analyzer, fact, &name).to_string(),
                name,
            };
            let others = ruled.entry(this.the.clone()).or_default();
            let earlier = others.iter().find(|other| {
                !one_form(other.at, *at)
                    && other.rules != this.rules
                    && other.recurs == this.recurs
                    && apart(&other.fact, fact)
            });
            if let Some(earlier) = earlier {
                said.push((*at, this.with(&earlier.shown)));
            }
            others.push(this);
        }
    }
    for (at, message) in said {
        let path = vec![Segment::Item(at)];
        let mut diagnostic = Diagnostic::warned(trees.get(at).cloned(), path, message);
        diagnostic.span = diagnostic.place(&checked.written);
        checked.diagnostics.push(diagnostic);
    }
    #[cfg(feature = "repository")]
    {
        checked.ruled = ruled.into_values().flatten().collect();
    }
}

/// The warning on `ruled` beside those of `stored`, the rules the database has
/// of its relation, but those the document writes.
#[cfg(feature = "repository")]
pub(crate) fn beside(
    ruled: &Ruled,
    stored: &[(Entity, Definition)],
    checked: &Checked,
) -> Option<Diagnostic> {
    let own: BTreeSet<&Entity> = checked.ruled.iter().flat_map(|it| &it.rules).collect();
    let others: BTreeSet<&Entity> = stored
        .iter()
        .filter(|(rule, _)| !own.contains(rule))
        .filter(|(_, rule)| {
            chosen(rule).any(|fact| recurs(rule, fact) == ruled.recurs && apart(fact, &ruled.fact))
        })
        .map(|(rule, _)| rule)
        .collect();
    if others.is_empty() {
        return None;
    }
    let path = vec![Segment::Item(ruled.at)];
    let mut diagnostic = Diagnostic::warned(None, path, ruled.beside(&others));
    diagnostic.span = diagnostic.place(&checked.written);
    Some(diagnostic)
}
