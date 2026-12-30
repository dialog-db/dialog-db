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

#[cfg(feature = "repository")]
use std::cmp::Ordering;
#[cfg(feature = "repository")]
use std::collections::BTreeMap;

use dialog_corpus::Value;
#[cfg(feature = "repository")]
use dialog_query::DeductiveRule;

use super::shape::Shaped;
use crate::data;
use crate::syntax::Syntax;
#[cfg(feature = "repository")]
use crate::{Error, Meta};

/// The relation a view's form is written under, beside its rule.
#[cfg(feature = "repository")]
pub(crate) const SHAPE: &str = "dialog.meta/shape";

/// The key of the form.
const FORM: &str = "form";

/// The key of the relations of the shapes it reads.
const READS: &str = "reads";

/// The key of the way the form was turned into the rule it stands beside. No
/// form is written with one yet: one that has none is of the first way
/// ([`super::stored`]), and a release that makes another writes its number.
#[cfg(feature = "repository")]
const VERSION: &str = "version";

/// The last way this release knows.
#[cfg(feature = "repository")]
const KNOWN: Value = Value::UnsignedInt(1);

/// What is written beside the rule of `shaped`, which `tree`, the
/// analyzer's primitive form, compiled to: the form, and the relations of
/// the shapes it reads, so that a reader asks for them at once. `None` for a
/// form no value says.
pub(crate) fn source(tree: &Syntax, shaped: &Shaped) -> Option<Value> {
    let reads = data::set(shaped.reads.iter().map(data::text)).ok()?;
    data::map([(FORM, tree.value().ok()?), (READS, reads)]).ok()
}

/// [`SHAPE`], as a relation.
#[cfg(feature = "repository")]
pub(crate) fn shape_attr() -> dialog_corpus::Relation {
    SHAPE.parse().expect("a relation")
}

/// The fact that `source` is what `rule` was written as.
#[cfg(feature = "repository")]
pub(crate) fn beside(rule: &DeductiveRule, source: &Value) -> Meta {
    Meta {
        the: shape_attr(),
        of: rule.this(),
        is: source.clone(),
    }
}

/// The form and the relations it reads that `source` says. A key this
/// release does not know is passed over, and a form of a later way of making
/// rules is refused as that: it would compile to another rule, or to none.
#[cfg(feature = "repository")]
pub(crate) fn read(source: &Value) -> Result<(Syntax, Vec<String>), Error> {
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
    if let Some(version) = parts.remove(VERSION) {
        match KNOWN.cmp_number(&version).ok_or_else(unread)? {
            Ordering::Less => {
                return Err(Error::Read(
                    "a newer release of Dialog-DB wrote it, in a form this one does not know. \
                     Update this app to draw it"
                        .into(),
                ));
            }
            Ordering::Equal => {}
            Ordering::Greater => return Err(unread()),
        }
    }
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
pub(crate) use from_branch::{drawn, known};

#[cfg(feature = "repository")]
mod from_branch {
    use std::collections::{BTreeMap, BTreeSet};

    use dialog_corpus::history::Edition;
    use dialog_corpus::{Entity, Relation, Selector, Value};
    use dialog_query::rule::statement::{derives_attr, on_entity, source_attr};
    use dialog_query::stream::TryStreamExt as _;
    use dialog_repository::Branch;
    use futures_util::future::{try_join, try_join_all};

    use super::{Shaped, read, shape_attr};
    use crate::analyze::{read_attributes, read_values};
    use crate::live::Reader;
    use crate::phase::claim::{Claim, Type};
    use crate::syntax::Syntax;
    use crate::view::shape::selected;
    use crate::{Analyzer, Checked, Diagnostic, Error, Segment, Step};

    /// The most views read for one document: each a view reads is asked for
    /// too, and a peer says which.
    const MOST: usize = 256;

    /// What the branch holds of the views a document asks for.
    pub(crate) struct Known {
        /// The analyzer, with the shape of each that is one. `None` where the
        /// branch holds none.
        pub(crate) analyzer: Option<Analyzer>,
        /// A warning on each form that asks for a view that is not drawn.
        pub(crate) said: Vec<Diagnostic>,
        /// The relations it looked for, found or not.
        pub(crate) asked: Vec<String>,
    }

    /// What the branch holds of one relation a view concludes.
    struct Held {
        /// The rules that conclude it and have a form beside them, the one
        /// stored last first.
        views: Vec<View>,
        /// Every rule that concludes it, with a form or without.
        rules: Vec<Entity>,
        /// Whether a select of the document asks for it, and so draws it: a
        /// form that says no markup is no view of it.
        drawn: bool,
    }

    /// A view as the branch holds it.
    struct View {
        /// The entity of its rule.
        rule: Entity,
        /// Each form written beside it and the relations it reads: one, and
        /// whatever a peer wrote beside that. Refused where none is read.
        forms: Result<Vec<(Syntax, Vec<String>)>, Error>,
    }

    impl Held {
        /// Each form, with the relations it reads.
        fn forms(&self) -> impl Iterator<Item = &(Syntax, Vec<String>)> {
            let forms = self
                .views
                .iter()
                .filter_map(|view| view.forms.as_ref().ok());
            forms.flatten()
        }

        /// The relations its forms read.
        fn reads(&self) -> impl Iterator<Item = &String> {
            self.forms().flat_map(|(_, reads)| reads)
        }
    }

    /// A fact read of the branch: its entity, its value and where it stands.
    struct Read {
        of: Entity,
        is: Value,
        standing: Option<(Edition, [u8; 32])>,
    }

    /// The views `branch` holds that `trees`, which came to `checked`, ask
    /// for and `analyzer` has no shape of, `None` where they ask for none.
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
        // What the document uninstalls it draws no more.
        let gone: BTreeSet<&Entity> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Unrule(rule) => Some(rule),
                _ => None,
            })
            .collect();
        let mut asked: BTreeMap<String, usize> = BTreeMap::new();
        let mut selects: BTreeSet<String> = BTreeSet::new();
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
                Some((relation, _, value, _)) => {
                    selects.insert(relation.clone());
                    vec![(relation, says_html(value))]
                }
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
        let mut found: BTreeMap<String, Held> = BTreeMap::new();
        // Each relation to look for, at the form that asks for it.
        let mut next = asked.clone();
        while !next.is_empty() {
            let asking = std::mem::take(&mut next);
            let read = asking.keys().map(|of| held(branch, of, &gone, env));
            let read = try_join_all(read);
            // What is read next: how much the least form that reads it reads,
            // and the document's form that asks.
            let mut wanted: BTreeMap<String, (usize, usize)> = BTreeMap::new();
            for ((relation, at), held) in asking.iter().zip(read.await?) {
                let Some(mut held) = held else {
                    continue;
                };
                held.drawn = selects.contains(relation);
                for (_, reads) in held.forms() {
                    let new = reads.iter().filter(|read| {
                        !asked.contains_key(*read)
                            && !own.contains(read.as_str())
                            && !analyzer.shapes().contains_key(*read)
                    });
                    for read in new {
                        let of = wanted.entry(read.clone()).or_insert((reads.len(), *at));
                        *of = (*of).min((reads.len(), *at));
                    }
                }
                found.insert(relation.clone(), held);
            }
            // A form that says it reads more than there is room for takes no
            // room from one that reads a few, as an author's does.
            let mut wanted: Vec<(usize, String, usize)> = wanted
                .into_iter()
                .map(|(read, (many, at))| (many, read, at))
                .collect();
            wanted.sort();
            wanted.truncate(MOST.saturating_sub(asked.len()));
            next.extend(wanted.into_iter().map(|(_, read, at)| (read, at)));
            asked.extend(next.iter().map(|(relation, at)| (relation.clone(), *at)));
        }
        let asked_for: Vec<String> = asked.keys().cloned().collect();
        if found.is_empty() {
            return Ok(Some(Known {
                analyzer: None,
                said: Vec::new(),
                asked: asked_for,
            }));
        }
        let mut with = analyzer.clone();
        let mut said: BTreeMap<String, String> = BTreeMap::new();
        for relation in found.keys() {
            keep(relation, &found, &mut with, &mut said, &mut Vec::new());
        }
        let said = said
            .into_iter()
            .filter_map(|(relation, message)| {
                let at = *asked.get(&relation)?;
                Some(Diagnostic::warned(None, vec![Segment::Item(at)], message))
            })
            .collect();
        Ok(Some(Known {
            analyzer: Some(with),
            said,
            asked: asked_for,
        }))
    }

    /// The views that the selects of `checked` are drawn by, with those they
    /// read, each by the rule `analyzer` keeps it as, and each of `asked` that
    /// it keeps none of.
    pub(crate) fn drawn(
        analyzer: &Analyzer,
        checked: &Checked,
        asked: Vec<String>,
    ) -> BTreeMap<String, Option<Entity>> {
        let mut views = BTreeMap::new();
        let mut next = asked;
        next.extend(checked.steps().iter().filter_map(|step| match step {
            Step::Subscribed(asked) => Some(asked.shaped.name.clone()),
            _ => None,
        }));
        while let Some(relation) = next.pop() {
            if views.contains_key(&relation) {
                continue;
            }
            let shape = analyzer.shapes().get(&relation);
            next.extend(shape.iter().flat_map(|shape| shape.reads.iter().cloned()));
            let rule = shape.and_then(|shape| shape.rule());
            views.insert(relation, rule.map(|rule| rule.this()));
        }
        views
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

    /// What `branch` holds of `relation` but the rules `gone`: `None` where no
    /// other rule that concludes it has a form beside it.
    async fn held<E: Reader>(
        branch: &Branch,
        relation: &str,
        gone: &BTreeSet<&Entity>,
        env: &E,
    ) -> Result<Option<Held>, Error> {
        let Some(on) = relation
            .parse::<Relation>()
            .ok()
            .and_then(|relation| on_entity(&relation))
        else {
            return Ok(None);
        };
        let deriving = Selector::new().the(derives_attr()).is(Value::Entity(on));
        let mut rules = facts(branch, deriving, env).await?;
        // The one stored last first: since when each has stood, so that
        // replicas holding the same facts agree and a copy of an app that
        // stores its view again at every start takes no later view's place.
        rules.sort_by(|one, two| (&two.standing, &two.of).cmp(&(&one.standing, &one.of)));
        let mut seen = BTreeSet::new();
        rules.retain(|rule| !gone.contains(&rule.of) && seen.insert(rule.of.clone()));
        let the = shape_attr();
        // A form is drawn of a rule that stands: one whose body was taken
        // away answers nothing, and what was said of it says nothing.
        let sources = rules.iter().map(|rule| {
            let written = Selector::new().the(the.clone()).of(rule.of.clone());
            let body = Selector::new().the(source_attr()).of(rule.of.clone());
            try_join(facts(branch, written, env), facts(branch, body, env))
        });
        let sources = try_join_all(sources).await?;
        let (rules, sources): (Vec<Read>, Vec<Vec<Read>>) = rules
            .into_iter()
            .zip(sources)
            .filter(|(_, (_, body))| !body.is_empty())
            .map(|(rule, (written, _))| (rule, written))
            .unzip();
        let rules: Vec<Entity> = rules.into_iter().map(|rule| rule.of).collect();
        let mut views = Vec::new();
        for (rule, sources) in rules.iter().zip(sources) {
            if sources.is_empty() {
                continue;
            }
            let mut forms = Vec::new();
            let mut unread = None;
            for source in &sources {
                match read(&source.is) {
                    Ok(form) => forms.push(form),
                    Err(error) => unread = Some(error),
                }
            }
            views.push(View {
                rule: rule.clone(),
                forms: match unread {
                    Some(error) if forms.is_empty() => Err(error),
                    _ => Ok(forms),
                },
            });
        }
        Ok((!views.is_empty()).then_some(Held {
            views,
            rules,
            drawn: false,
        }))
    }

    /// Each fact of `selector`.
    async fn facts<E: Reader>(
        branch: &Branch,
        selector: Selector<dialog_corpus::selector::Constrained>,
        env: &E,
    ) -> Result<Vec<Read>, Error> {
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
            // Since when the fact holds, as the engine dates a rule: one
            // stored again while it stands is no newer for it.
            let standing = row.first_standing();
            let fact = row.to_owned().map_err(|error| refused(&error))?;
            found.push(Read {
                of: fact.of,
                is: fact.is,
                standing,
            });
        }
        Ok(found)
    }

    /// Have `analyzer` keep the shape of the view of `relation` that `found`
    /// holds, after those it reads, and say in `said` what its author has to
    /// know: that no view is drawn and why, or that several rules conclude
    /// the relation and which is drawn.
    ///
    /// Of several the one stored last is drawn, or the last before it that
    /// can be: a peer's view that this page refuses takes no other's place.
    /// A read of the relation as data elects for each subject: where the
    /// rules read the same facts it answers this view too, since of answers
    /// that stand equal the later rule's is elected. Where one rule's facts
    /// are newer for a subject, or only another rule answers one, the two
    /// differ, and the warning says so (#2149).
    fn keep(
        relation: &str,
        found: &BTreeMap<String, Held>,
        analyzer: &mut Analyzer,
        said: &mut BTreeMap<String, String>,
        within: &mut Vec<String>,
    ) {
        if analyzer.shapes().contains_key(relation)
            || said.contains_key(relation)
            || within.iter().any(|name| name == relation)
        {
            return;
        }
        let Some(held) = found.get(relation) else {
            return;
        };
        within.push(relation.to_string());
        for read in held.reads() {
            keep(read, found, analyzer, said, within);
        }
        within.pop();
        let mut refused = Vec::new();
        let mut drawn = None;
        for view in &held.views {
            match shape(relation, view, held.drawn, analyzer) {
                Ok(shaped) => {
                    analyzer.keep_shape(&shaped);
                    drawn = Some(&view.rule);
                    break;
                }
                Err(error) => refused.push((&view.rule, error)),
            }
        }
        let why = |(rule, error): &(&Entity, Error)| format!("{rule} is not drawn: {error}");
        let whole = || format!("the view the branch holds of {relation} is read whole, not drawn");
        let message = match (drawn, held.rules.as_slice()) {
            (Some(_), [_]) => return,
            (None, [_]) => {
                let errors = refused.iter().map(|(_, error)| error.to_string());
                format!("{}: {}", whole(), errors.collect::<Vec<_>>().join("; "))
            }
            (drawn, rules) => {
                let others: Vec<String> = rules
                    .iter()
                    .filter(|rule| Some(*rule) != drawn)
                    .map(|rule| format!("`(uninstall {rule})`"))
                    .collect();
                let first = match drawn {
                    Some(rule) => format!(
                        "{} rules conclude {relation}, and the view stored last is drawn, \
                         {rule}, for every subject. A read of {relation} as data chooses \
                         among these rules for each subject: the one whose facts were \
                         written last, and this view where they were written together. So \
                         where the rules read different facts it may answer what another \
                         of them says, or a subject this view leaves out. To have one answer, and keep this view alone, {}",
                        rules.len(),
                        others.join(" and ")
                    ),
                    None => format!(
                        "{}. {} rules conclude it: to take one away, {}",
                        whole(),
                        rules.len(),
                        others.join(" or ")
                    ),
                };
                let first = [first].into_iter().chain(refused.iter().map(why));
                first.collect::<Vec<_>>().join(". ")
            }
        };
        said.insert(relation.to_string(), message);
    }

    /// The shape a form of `view` compiles to, where it is the rule it is
    /// written beside and the page's policy takes its markup, which it has to
    /// have where the view is `drawn`.
    fn shape(
        relation: &str,
        view: &View,
        drawn: bool,
        analyzer: &Analyzer,
    ) -> Result<Shaped, Error> {
        let forms = match &view.forms {
            Ok(forms) => forms,
            Err(error) => return Err(Error::Refused(error.to_string())),
        };
        let mut refused =
            Error::Refused(format!("what {} is written as is another rule", view.rule));
        for (form, _) in forms {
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
                    && shaped.rule().is_some_and(|rule| rule.this() == view.rule)
                {
                    if drawn && !says_html(&shaped.value) {
                        refused = Error::Refused("what it concludes is no markup, `:html`".into());
                        continue;
                    }
                    match shaped.templated(analyzer.policies()) {
                        Ok(_) => return Ok(*shaped),
                        Err(error) => refused = error,
                    }
                }
            }
        }
        Err(refused)
    }
}
