//! A view another program wrote, drawn from what the branch holds.
//!
//! A view is stored as rules ([`super::stored`]), and a program that never
//! read its form is answered its value by them, whole. To draw it, and to
//! change only what changed of it, takes what its author wrote: which parts
//! are markup and which are read. So a program that stores a view writes its
//! form beside the author's rule, `dialog.meta/shape`, and one that asks
//! for a view it does not know reads that form and compiles it again.
//!
//! A peer writes what it likes, so nothing read here is trusted for what it
//! says of itself. A form counts only where it compiles to the very rule it
//! is written beside, which the rule's entity, a hash of it, says; and its
//! markup is held to the policy of the page that asks, as a form written
//! there is. One that fails either is said so in a warning, and the view is
//! answered whole, as the engine answers the rule.

use std::collections::BTreeMap;

use dialog_corpus::Value;
use dialog_query::DeductiveRule;

use super::shape::Shaped;
use crate::syntax::Syntax;
use crate::{Error, Meta, data};

/// The relation a view's form is written under, beside its rule.
pub(crate) const SHAPE: &str = "dialog.meta/shape";

/// The key of the form.
const FORM: &str = "form";

/// The key of the relations of the shapes it reads.
const READS: &str = "reads";

/// What is written beside the rule of `shaped`, which `tree`, the
/// analyzer's primitive form, compiled to: the form, and the relations of
/// the shapes it reads, so that a reader asks for them at once. `None` for a
/// form no value says.
pub(crate) fn source(tree: &Syntax, shaped: &Shaped) -> Option<Value> {
    let reads = data::set(shaped.reads.iter().map(data::text)).ok()?;
    data::map([(FORM, tree.value().ok()?), (READS, reads)]).ok()
}

/// The fact that `source` is what `rule` was written as.
pub(crate) fn beside(rule: &DeductiveRule, source: &Value) -> Meta {
    Meta {
        the: SHAPE.parse().expect("a relation"),
        of: rule.this(),
        is: source.clone(),
    }
}

/// The form and the relations it reads that `source` says.
fn read(source: &Value) -> Result<(Syntax, Vec<String>), Error> {
    let unread = || Error::Read("what it is written as is no form of a view".into());
    let Value::Composite(held) = source else {
        return Err(unread());
    };
    if !held.is_map() {
        return Err(unread());
    }
    let mut parts: BTreeMap<String, Value> = held
        .entries()
        .filter_map(|(key, value)| match key {
            Value::String(key) => Some((key, value)),
            _ => None,
        })
        .collect();
    let form = Syntax::of_value(&parts.remove(FORM).ok_or_else(unread)?)?;
    let reads = match parts.remove(READS) {
        Some(Value::Composite(held)) if held.is_set() => held
            .items()
            .filter_map(|item| match item {
                Value::String(relation) => Some(relation),
                _ => None,
            })
            .collect(),
        _ => return Err(unread()),
    };
    Ok((form, reads))
}

#[cfg(feature = "repository")]
pub(crate) use from_branch::known;

#[cfg(feature = "repository")]
mod from_branch {
    use std::collections::{BTreeMap, BTreeSet};

    use dialog_corpus::{Entity, Relation, Selector, Value};
    use dialog_query::rule::statement::{derives_attr, on_entity};
    use dialog_query::stream::TryStreamExt as _;
    use dialog_repository::Branch;
    use futures_util::future::try_join_all;

    use super::{SHAPE, Shaped, read};
    use crate::analyze::{read_attributes, read_values};
    use crate::live::Reader;
    use crate::phase::claim::{Claim, Type};
    use crate::syntax::Syntax;
    use crate::view::policy::UI;
    use crate::view::shape::selected;
    use crate::{Analyzer, Checked, Diagnostic, Error, Segment, Step};

    /// The most views read for one document: each a view reads is asked for
    /// too, and a peer says which.
    const MOST: usize = 256;

    /// What the branch holds of the views a document asks for.
    pub(crate) struct Known {
        /// The analyzer, with the shape of each that is one.
        pub(crate) analyzer: Analyzer,
        /// A warning on each form that asks for a view that is not drawn.
        pub(crate) said: Vec<Diagnostic>,
    }

    /// A view as the branch holds it.
    struct Held {
        /// The entity of its rule.
        rule: Entity,
        /// Each form written beside it and the relations it reads: one, and
        /// whatever a peer wrote beside that.
        forms: Vec<(Syntax, Vec<String>)>,
    }

    /// The views `branch` holds that `trees`, which came to `checked`, ask
    /// for and `analyzer` has no shape of, `None` where they ask for none
    /// that the branch holds.
    ///
    /// Only a relation claimed to hold markup is looked for, `:as {:html
    /// any}`, or one of any value read as `{:html ?html}`: the select waits
    /// for the look, one trip or two where the replica holds nothing yet, and
    /// no other select does.
    pub(crate) async fn known<E: Reader>(
        analyzer: &Analyzer,
        branch: &Branch,
        trees: &[Syntax],
        checked: &Checked,
        env: &E,
    ) -> Result<Option<Known>, Error> {
        let own: BTreeSet<&str> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Shaped(shaped) => Some(shaped.name.as_str()),
                _ => None,
            })
            .collect();
        let mut asked: BTreeMap<String, usize> = BTreeMap::new();
        let mut ask = |relation: String, at: usize, drawn: &dyn Fn(&str) -> bool| {
            let known = own.contains(relation.as_str())
                || analyzer.shapes().contains_key(&relation)
                || asked.contains_key(&relation);
            if !known && drawn(&relation) {
                asked.insert(relation, at);
            }
        };
        for (tree, at) in checked.analyzed().iter().zip(&checked.analyzed_forms) {
            let reads: Vec<(String, bool)> = match selected(tree) {
                Some((relation, _, value, _)) => vec![(relation, says_html(value))],
                None => read_attributes(tree)
                    .into_iter()
                    .map(|relation| {
                        let html = read_values(tree, &relation).iter().any(says_html);
                        (relation, html)
                    })
                    .collect(),
            };
            for (relation, html) in reads {
                let drawn = |relation: &str| {
                    let known = analyzer.relations().kept_under(relation);
                    let given = checked.landing.declared.given_under(relation);
                    known
                        .into_iter()
                        .chain(given)
                        .any(|claim| markup(claim, html))
                };
                ask(relation, *at, &drawn);
            }
        }
        // A form that places a view in its own may be refused for want of
        // it, and comes to nothing: what it asks for is what it names.
        if checked.refusals().next().is_some() {
            let claims = crate::syntax_rules::relations(analyzer, trees);
            for (at, tree) in trees.iter().enumerate() {
                let mut named = BTreeSet::new();
                labels(tree, &mut named);
                for claim in named.iter().flat_map(|name| claims.claims(name)) {
                    ask(claim.the.clone(), at, &|_| markup(claim, true));
                }
            }
        }
        if asked.is_empty() {
            return Ok(None);
        }
        let mut found: BTreeMap<String, Result<Held, Error>> = BTreeMap::new();
        let mut next: BTreeSet<String> = asked.keys().cloned().collect();
        while !next.is_empty() {
            let relations = std::mem::take(&mut next);
            let read = try_join_all(relations.iter().map(|relation| held(branch, relation, env)));
            for (relation, held) in relations.iter().zip(read.await?) {
                let Some(held) = held else {
                    continue;
                };
                if let Ok(held) = &held {
                    let reads = held.forms.iter().flat_map(|(_, reads)| reads);
                    next.extend(reads.cloned());
                }
                found.insert(relation.clone(), held);
            }
            next.retain(|relation| {
                !found.contains_key(relation)
                    && !relations.contains(relation)
                    && !own.contains(relation.as_str())
                    && !analyzer.shapes().contains_key(relation)
            });
            if found.len() + next.len() > MOST {
                break;
            }
        }
        if found.is_empty() {
            return Ok(None);
        }
        let mut with = analyzer.clone();
        let mut refused: BTreeMap<String, String> = BTreeMap::new();
        for relation in found.keys() {
            keep(relation, &found, &mut with, &mut refused, &mut Vec::new());
        }
        let said = refused
            .iter()
            .filter_map(|(relation, why)| {
                let at = *asked.get(relation)?;
                let message = format!(
                    "the view the branch holds of {relation} is read whole, not drawn: {why}"
                );
                Some(Diagnostic::warned(None, vec![Segment::Item(at)], message))
            })
            .collect();
        Ok(Some(Known {
            analyzer: with,
            said,
        }))
    }

    /// Whether what `claim` holds is markup: a record with it, or any value
    /// where the read says `html`.
    fn markup(claim: &Claim, html: bool) -> bool {
        match claim.value() {
            Type::Any => html,
            Type::Record(members) => members.iter().any(|(member, _)| member == "html"),
            _ => false,
        }
    }

    /// Whether `value`, what a read finds, is a record with markup.
    fn says_html(value: &Syntax) -> bool {
        match value {
            Syntax::Map(entries) => entries
                .iter()
                .any(|(key, _)| matches!(key, Syntax::Reference(name) if name == "html")),
            Syntax::Application(_, operand) => operand
                .items
                .iter()
                .chain(operand.terms.values())
                .any(says_html),
            _ => false,
        }
    }

    /// The names of relations written in `tree`, each with no star.
    fn labels(tree: &Syntax, into: &mut BTreeSet<String>) {
        if let Some(name) = tree.as_label() {
            into.insert(name.trim_end_matches('*').to_string());
        }
        match tree {
            Syntax::Application(operator, operand) => {
                labels(operator, into);
                let parts = operand.items.iter().chain(operand.terms.values());
                parts.for_each(|part| labels(part, into));
            }
            Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
                labels(key, into);
                labels(value, into);
            }),
            Syntax::Tuple(items) => items.iter().for_each(|item| labels(item, into)),
            Syntax::Said(form, _) => labels(form, into),
            _ => {}
        }
    }

    /// The one view `branch` holds of `relation`: `None` where it holds none,
    /// and refused where it holds several, or one that cannot be read.
    async fn held<E: Reader>(
        branch: &Branch,
        relation: &str,
        env: &E,
    ) -> Result<Option<Result<Held, Error>>, Error> {
        let Some(on) = relation
            .parse::<Relation>()
            .ok()
            .and_then(|relation| on_entity(&relation))
        else {
            return Ok(None);
        };
        let deriving = Selector::new().the(derives_attr()).is(Value::Entity(on));
        let rules: BTreeSet<Entity> = facts(branch, deriving, env)
            .await?
            .into_iter()
            .map(|(rule, _)| rule)
            .collect();
        let the: Relation = SHAPE.parse().expect("a relation");
        let sources = rules.iter().map(|rule| {
            let written = Selector::new().the(the.clone()).of(rule.clone());
            facts(branch, written, env)
        });
        let sources = try_join_all(sources).await?;
        if sources.iter().all(Vec::is_empty) {
            return Ok(None);
        }
        if rules.len() > 1 {
            let named: Vec<String> = rules.iter().map(ToString::to_string).collect();
            return Ok(Some(Err(Error::Refused(format!(
                "{} rules conclude it, {}. Retract all but one, `(retract {})`",
                named.len(),
                named.join(" and "),
                named[0]
            )))));
        }
        let mut forms = Vec::new();
        let mut unread = None;
        for (_, source) in sources.iter().flatten() {
            match read(source) {
                Ok(form) => forms.push(form),
                Err(error) => unread = Some(error),
            }
        }
        Ok(match (rules.into_iter().next(), unread) {
            (Some(_), Some(error)) if forms.is_empty() => Some(Err(error)),
            (Some(rule), _) => Some(Ok(Held { rule, forms })),
            _ => None,
        })
    }

    /// Each fact of `selector`, its entity and its value.
    async fn facts<E: Reader>(
        branch: &Branch,
        selector: Selector<dialog_corpus::selector::Constrained>,
        env: &E,
    ) -> Result<Vec<(Entity, Value)>, Error> {
        let refused = |error: &dyn std::fmt::Display| {
            Error::Read(format!("the views of the branch were not read: {error}"))
        };
        let rows = branch
            .claims()
            .select(selector)
            .perform(env)
            .await
            .map_err(|error| refused(&error))?;
        let mut rows = std::pin::pin!(rows);
        let mut found = Vec::new();
        while let Some(row) = rows.try_next().await.map_err(|error| refused(&error))? {
            let fact = row.to_owned().map_err(|error| refused(&error))?;
            found.push((fact.of, fact.is));
        }
        Ok(found)
    }

    /// Have `analyzer` keep the shape of `relation` as `found` holds it, and
    /// those it reads before it; or say in `refused` why it has none.
    fn keep(
        relation: &str,
        found: &BTreeMap<String, Result<Held, Error>>,
        analyzer: &mut Analyzer,
        refused: &mut BTreeMap<String, String>,
        within: &mut Vec<String>,
    ) {
        if analyzer.shapes().contains_key(relation)
            || refused.contains_key(relation)
            || within.iter().any(|name| name == relation)
        {
            return;
        }
        let held = match found.get(relation) {
            Some(Ok(held)) => held,
            Some(Err(error)) => {
                refused.insert(relation.to_string(), error.to_string());
                return;
            }
            None => return,
        };
        within.push(relation.to_string());
        for read in held.forms.iter().flat_map(|(_, reads)| reads) {
            keep(read, found, analyzer, refused, within);
        }
        within.pop();
        match shape(relation, held, analyzer) {
            Ok(shaped) => analyzer.keep_shape(&shaped),
            Err(error) => {
                refused.insert(relation.to_string(), error.to_string());
            }
        }
    }

    /// The shape a form of `held` compiles to, where it is the rule it is
    /// written beside and the page's policy takes its markup.
    fn shape(relation: &str, held: &Held, analyzer: &Analyzer) -> Result<Shaped, Error> {
        let mut refused =
            Error::Refused(format!("what {} is written as is another rule", held.rule));
        for (form, _) in &held.forms {
            let steps = match crate::compile::compiled_with(form, analyzer.shapes()) {
                Ok(steps) => steps,
                Err(error) => {
                    refused = error;
                    continue;
                }
            };
            for step in steps {
                if let Step::Shaped(shaped) = step
                    && shaped.name == relation
                    && shaped.rule().is_some_and(|rule| rule.this() == held.rule)
                {
                    shaped.templated(analyzer.policies())?;
                    return Ok(*shaped);
                }
            }
        }
        Err(refused)
    }
}
