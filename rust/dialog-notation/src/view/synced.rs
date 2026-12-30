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
//! is written beside, which the rule's entity, a hash of it, says; what it
//! says it reads counts only where that rule reads it, or one that collects a
//! list for it; and its markup is held to the policy of the page that asks, as
//! a form written there is. One that fails either is said so in a warning, and
//! the view is answered whole, as the engine answers the rule.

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

    use dialog_corpus::{Entity, Relation, Selector, Standing, Value};
    use dialog_query::DeductiveRule;
    use dialog_query::rule::statement::{
        derives_attr, derives_entities, on_entity, reads_entities, source_attr,
    };
    use dialog_query::stream::TryStreamExt as _;
    use dialog_repository::{Branch, Entry, RuleError};
    use futures_util::future::{try_join, try_join_all};

    use super::{Shaped, read, shape_attr};
    use crate::analyze::{read_attributes, read_values};
    use crate::live::Reader;
    use crate::phase::claim::{Claim, Type};
    use crate::syntax::Syntax;
    use crate::view::answering::Answering;
    use crate::view::shape::selected;
    use crate::{Analyzer, Checked, Diagnostic, Error, Segment, Step};

    /// The most views read for one document: each a view reads is asked for
    /// too, and a peer says which.
    const MOST: usize = 256;

    /// The most rules a warning names of one relation: a peer stores as many
    /// as it likes.
    const NAMED: usize = 8;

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
        /// Each form written beside it and those of the relations it says it
        /// reads that the rule's body reads: one, and whatever a peer wrote
        /// beside that. Refused where a read answers nothing by the rule, or
        /// no form of it is read.
        forms: Result<Vec<(Syntax, Vec<String>)>, Undrawn>,
    }

    /// Why a view is not drawn.
    #[derive(Clone)]
    struct Undrawn {
        why: String,
        /// Whether its rule is set aside, so that a read answers nothing by it.
        aside: bool,
    }

    /// Why a view whose rule a read sets aside is not drawn.
    fn aside(reason: &dyn std::fmt::Display) -> Undrawn {
        Undrawn {
            why: format!("its rule was set aside, and a read answers nothing by it: {reason}"),
            aside: true,
        }
    }

    impl From<Error> for Undrawn {
        fn from(error: Error) -> Self {
            Undrawn {
                why: error.to_string(),
                aside: false,
            }
        }
    }

    /// The rule stored under `entity`, one of `bodies`, which `entity` is a
    /// hash of. What it concludes is for the caller to ask: the branch finds a
    /// rule by what is written beside it, which a peer may write.
    fn body(entity: &Entity, bodies: &[Read]) -> Option<DeductiveRule> {
        bodies
            .iter()
            .filter_map(|body| match &body.is {
                Value::Bytes(bytes) => DeductiveRule::decode(bytes).ok(),
                _ => None,
            })
            .find(|rule| rule.stored_as(entity))
    }

    /// The rules that a read of each of `relations` runs without, though the
    /// branch holds them: of those that conclude it, and of those behind them,
    /// each with why.
    ///
    /// The select that follows reads the same rules, and finds them held.
    async fn left_out<E: Reader>(
        branch: &Branch,
        relations: &[String],
        env: &E,
    ) -> Result<BTreeMap<Entity, RuleError>, Error> {
        let refused = |error: &dyn std::fmt::Display| {
            Error::Read(format!("the rules of the branch were not read: {error}"))
        };
        let query = branch.query();
        let relations = relations.iter().filter_map(|of| of.parse().ok());
        let asked = relations.map(|relation: Relation| {
            let query = &query;
            async move {
                let asked = query.select(Answering::of(&relation)?).perform(env);
                let read = asked.try_report().await;
                let (_, report) = read.map_err(|error| refused(&error))?;
                Ok::<_, Error>(report.entries())
            }
        });
        let entries = try_join_all(asked).await?.into_iter().flatten();
        let skipped = entries.filter_map(|entry| match entry {
            Entry::RuleSkipped { rule, reason, .. } => Some((rule, reason)),
            _ => None,
        });
        Ok(skipped.collect())
    }

    /// A relation whose view is not settled yet.
    struct Open<'a> {
        relation: &'a str,
        held: &'a Held,
        /// Which of its views is looked at: those before it are refused.
        at: usize,
        /// The forms of that view not compiled yet, each with the relations it
        /// says it reads that may not be settled.
        left: Vec<(&'a Syntax, Vec<&'a str>)>,
        /// Why the last form of that view that was compiled is not drawn.
        why: Option<Undrawn>,
        /// The views before it, each with why.
        refused: Vec<(&'a Entity, Undrawn)>,
    }

    impl<'a> Open<'a> {
        fn new(relation: &'a str, held: &'a Held, found: &'a BTreeMap<String, Held>) -> Self {
            let mut open = Open {
                relation,
                held,
                at: 0,
                left: Vec::new(),
                why: None,
                refused: Vec::new(),
            };
            open.look(found);
            open
        }

        /// Have the forms of the view it is at to compile.
        fn look(&mut self, found: &'a BTreeMap<String, Held>) {
            let Some(view) = self.held.views.get(self.at) else {
                return;
            };
            match &view.forms {
                Ok(forms) => {
                    let forms = forms.iter().map(|(form, reads)| {
                        let reads = reads.iter().map(String::as_str);
                        (
                            form,
                            reads.filter(|read| found.contains_key(*read)).collect(),
                        )
                    });
                    self.left = forms.collect();
                }
                Err(why) => self.why = Some(why.clone()),
            }
        }

        /// Give up the view it is at, which reads itself through others.
        fn circles(&mut self) {
            self.left.clear();
            let said = "it reads itself through the views it reads";
            self.why = Some(Error::Refused(said.into()).into());
        }

        /// Have `analyzer` keep the shape of the first view that is drawn, and
        /// say which: `None` while a form waits for a relation of `open`, and
        /// `Some(None)` where no view is.
        ///
        /// A form waits for what it says it reads and its rule reads, and for
        /// nothing else, so what a peer's form says keeps no form waiting.
        fn settle(
            &mut self,
            found: &'a BTreeMap<String, Held>,
            open: &BTreeMap<&'a str, Open<'a>>,
            analyzer: &mut Analyzer,
        ) -> Option<Option<&'a Entity>> {
            while let Some(view) = self.held.views.get(self.at) {
                let mut waiting = Vec::new();
                for (form, mut reads) in std::mem::take(&mut self.left) {
                    while reads.last().is_some_and(|read| !open.contains_key(read)) {
                        reads.pop();
                    }
                    if !reads.is_empty() {
                        waiting.push((form, reads));
                        continue;
                    }
                    match shape(self.relation, view, form, self.held.drawn, analyzer) {
                        Ok(shaped) => {
                            analyzer.keep_shape(&shaped);
                            return Some(Some(&view.rule));
                        }
                        Err(why) => self.why = Some(why),
                    }
                }
                if !waiting.is_empty() {
                    self.left = waiting;
                    return None;
                }
                let why = self.why.take().unwrap_or_else(|| another(view));
                self.refused.push((&view.rule, why));
                self.at += 1;
                self.look(found);
            }
            Some(None)
        }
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

        /// Draw no view that a read is not answered by: one whose rule is of
        /// `out`, those the engine leaves out, or whose list is collected by
        /// one that is.
        fn set_aside(&mut self, out: &BTreeMap<Entity, RuleError>) {
            if out.is_empty() {
                return;
            }
            for view in &mut self.views {
                if let Some(reason) = out.get(&view.rule) {
                    view.forms = Err(aside(reason));
                    continue;
                }
                let Ok(forms) = &mut view.forms else {
                    continue;
                };
                let mut emptied = None;
                forms.retain(|(form, _)| {
                    let behind = behind(form, &view.rule);
                    let reason = behind.iter().find_map(|rule| out.get(&rule.this()));
                    emptied = reason.or(emptied);
                    reason.is_none()
                });
                if let (true, Some(reason)) = (forms.is_empty(), emptied) {
                    let why = format!(
                        "the rule that collects a list for it was set aside, and a read answers \
                         that list empty: {reason}"
                    );
                    view.forms = Err(Undrawn { why, aside: false });
                }
            }
        }
    }

    /// A fact read of the branch.
    struct Read {
        of: Entity,
        is: Value,
        /// Where the last commit that wrote it stands.
        standing: Standing,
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
                Some(read) => {
                    selects.insert(read.relation.clone());
                    vec![(read.relation, says_html(read.term))]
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
        let drawn: Vec<String> = asked.keys().cloned().collect();
        let walked = walk(analyzer, branch, asked, &selects, &own, &gone, env);
        // What a view reads lies behind what it is of, so what the engine says
        // of those the document asks for it says of every view they place:
        // asked once, beside the walk, which waits for none of it.
        let ((mut found, asked), out) = try_join(walked, left_out(branch, &drawn, env)).await?;
        for held in found.values_mut() {
            held.set_aside(&out);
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
        let said = keep(&found, &mut with)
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

    /// What `branch` holds of each relation of `asked`, at the form of the
    /// document that asks for it, and of each that a view of those says it
    /// reads and its rule reads; with every relation looked for.
    async fn walk<E: Reader>(
        analyzer: &Analyzer,
        branch: &Branch,
        mut asked: BTreeMap<String, usize>,
        selects: &BTreeSet<String>,
        own: &BTreeSet<&str>,
        gone: &BTreeSet<&Entity>,
        env: &E,
    ) -> Result<(BTreeMap<String, Held>, BTreeMap<String, usize>), Error> {
        let mut found: BTreeMap<String, Held> = BTreeMap::new();
        let mut next = asked.clone();
        while !next.is_empty() {
            let asking = std::mem::take(&mut next);
            let read = asking.keys().map(|of| held(branch, of, gone, env));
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
        Ok((found, asked))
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
        let Ok(the) = relation.parse::<Relation>() else {
            return Ok(None);
        };
        let Some(on) = on_entity(&the) else {
            return Ok(None);
        };
        let deriving = Selector::new()
            .the(derives_attr())
            .is(Value::Entity(on.clone()));
        let mut rules = facts(branch, deriving, env).await?;
        if rules.is_empty() {
            return Ok(None);
        }
        // The one stored last first: since when each has stood, as a read
        // dates the rules it elects among, so that replicas holding the same
        // facts agree and a copy of an app that stores its view again at
        // every start takes no later view's place.
        rules.sort_by(|one, two| (&two.standing, &two.of).cmp(&(&one.standing, &one.of)));
        let mut seen = BTreeSet::new();
        rules.retain(|rule| !gone.contains(&rule.of) && seen.insert(rule.of.clone()));
        let shape = shape_attr();
        // A form is drawn of a rule that stands: one whose body was taken
        // away answers nothing, and what was said of it says nothing.
        let sources = rules.iter().map(|rule| {
            let written = Selector::new().the(shape.clone()).of(rule.of.clone());
            let body = Selector::new().the(source_attr()).of(rule.of.clone());
            try_join(facts(branch, written, env), facts(branch, body, env))
        });
        let sources = try_join_all(sources).await?;
        let mut standing = Vec::new();
        let mut views = Vec::new();
        for (read_as, (sources, bodies)) in rules.into_iter().zip(sources) {
            if bodies.is_empty() {
                continue;
            }
            let rule = read_as.of;
            standing.push(rule.clone());
            if sources.is_empty() {
                continue;
            }
            // A form is taken at its word for nothing it says it reads: one
            // that names a relation its rule does not read asks for none, and
            // closes no circle.
            let forms = match body(&rule, &bodies) {
                None => Err(aside(&RuleError::Forged)),
                Some(body) if !derives_entities(&body).contains(&on) => {
                    Err(aside(&"it concludes another relation"))
                }
                Some(body) => {
                    let direct = reads_entities(&body);
                    let mut forms = Vec::new();
                    let mut refused = None;
                    for source in &sources {
                        match read(&source.is) {
                            Ok((form, says)) => {
                                let says = vouched(&form, &rule, &direct, says);
                                forms.push((form, says));
                            }
                            Err(error) => refused = Some(error.into()),
                        }
                    }
                    match refused {
                        Some(why) if forms.is_empty() => Err(why),
                        _ => Ok(forms),
                    }
                }
            };
            views.push(View { rule, forms });
        }
        Ok((!views.is_empty()).then_some(Held {
            views,
            rules: standing,
            drawn: false,
        }))
    }

    /// Of `says`, the relations `form` says it reads, those that the rule
    /// stored under `entity` reads, whose body reads `direct`, or one behind
    /// it ([`behind`]).
    fn vouched(
        form: &Syntax,
        entity: &Entity,
        direct: &BTreeSet<Entity>,
        mut says: Vec<String>,
    ) -> Vec<String> {
        let read = |by: &BTreeSet<Entity>, relation: &String| {
            let on = relation.parse().ok().and_then(|the| on_entity(&the));
            on.is_some_and(|on| by.contains(&on))
        };
        if says.iter().all(|relation| read(direct, relation)) {
            return says;
        }
        let behind = behind(form, entity);
        let behind = behind.iter().flat_map(reads_entities).collect();
        says.retain(|relation| read(direct, relation) || read(&behind, relation));
        says
    }

    /// The rules `form` is stored as, where it is the one stored under
    /// `entity`: that one, and those that collect a list for it.
    ///
    /// A list a view holds is collected by a rule of its own, and the view's
    /// rule reads what that one concludes under a name that is a hash of it
    /// ([`super::super::stored`]). So a form that compiles to the rule
    /// compiles to those behind it too: what they read the view reads, and
    /// with one of them set aside it has no list. What a rule is stored as
    /// does not follow from the shapes it places, so none is needed for this.
    fn behind(form: &Syntax, entity: &Entity) -> Vec<DeductiveRule> {
        let steps = crate::compile::compiled_with(form, &Default::default()).unwrap_or_default();
        let shaped = steps.into_iter().filter_map(|step| match step {
            Step::Shaped(shaped) => Some(shaped),
            _ => None,
        });
        shaped
            .filter(|shaped| shaped.rule().is_some_and(|rule| rule.this() == *entity))
            .flat_map(|shaped| shaped.stored)
            .collect()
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
            let standing = Standing::new(row.first_standing());
            let fact = row.to_owned().map_err(|error| refused(&error))?;
            found.push(Read {
                of: fact.of,
                is: fact.is,
                standing,
            });
        }
        Ok(found)
    }

    /// Have `analyzer` keep the shape of the view of each relation of `found`,
    /// each after those it reads, and give what its author has to know of it:
    /// that no view is drawn and why, or that several rules conclude the
    /// relation and which is drawn.
    ///
    /// Of several the one stored last is drawn, or the last before it that
    /// can be: a peer's view that this page refuses takes no other's place.
    /// A read of the relation as data elects for each subject: where the
    /// rules read the same facts it answers this view too, since of answers
    /// that stand equal the later rule's is elected. Where one rule's facts
    /// are newer for a subject, or only another rule answers one, the two
    /// differ, and the warning says so (#2149).
    fn keep(found: &BTreeMap<String, Held>, analyzer: &mut Analyzer) -> BTreeMap<String, String> {
        let mut open: BTreeMap<&str, Open> = found
            .iter()
            .map(|(relation, held)| (relation.as_str(), Open::new(relation, held, found)))
            .collect();
        let mut said = BTreeMap::new();
        while !open.is_empty() {
            let before = open.len();
            for relation in found.keys().map(String::as_str) {
                let Some(mut one) = open.remove(relation) else {
                    continue;
                };
                match one.settle(found, &open, analyzer) {
                    Some(drawn) => {
                        if let Some(message) = message(relation, one.held, drawn, &one.refused) {
                            said.insert(relation.to_string(), message);
                        }
                    }
                    None => {
                        open.insert(relation, one);
                    }
                }
            }
            if open.len() < before {
                continue;
            }
            // Those left wait for each other, so some read themselves, and a
            // read answers all of them: the engine has set aside what it would
            // not run. A form is compiled after those it reads, so one of the
            // circle is not drawn: one that has another view to fall back on,
            // where there is one, and the same on every replica.
            let last = circling(&open).into_iter().max_by_key(|relation| {
                let one = &open[*relation];
                (one.held.views.len() > one.at + 1, *relation)
            });
            match last.and_then(|relation| open.get_mut(relation)) {
                Some(one) => one.circles(),
                None => break,
            }
        }
        said
    }

    /// The relations of `open` whose view reads itself through the others.
    fn circling<'a>(open: &BTreeMap<&'a str, Open<'a>>) -> Vec<&'a str> {
        let names: Vec<&str> = open.keys().copied().collect();
        // A bit for each relation that a view waits for.
        let words = names.len().div_ceil(64);
        let mut waits = vec![vec![0u64; words]; names.len()];
        for (row, one) in waits.iter_mut().zip(open.values()) {
            for read in one.left.iter().flat_map(|(_, reads)| reads) {
                if let Ok(at) = names.binary_search(read) {
                    row[at / 64] |= 1 << (at % 64);
                }
            }
        }
        // Whatever each reaches: by way of each relation in turn.
        for by in 0..names.len() {
            let reached = waits[by].clone();
            for row in &mut waits {
                if row[by / 64] & (1 << (by % 64)) != 0 {
                    row.iter_mut().zip(&reached).for_each(|(to, of)| *to |= of);
                }
            }
        }
        let circling = names.iter().enumerate();
        circling
            .filter(|(at, _)| waits[*at][at / 64] & (1 << (at % 64)) != 0)
            .map(|(_, name)| *name)
            .collect()
    }

    /// The first [`NAMED`] of `parts`, and how many are left out.
    fn few(mut parts: impl Iterator<Item = String>, by: &str) -> String {
        let named: Vec<String> = parts.by_ref().take(NAMED).collect();
        let named = named.join(by);
        match parts.count() {
            0 => named,
            more => format!("{named}, and {more} more"),
        }
    }

    /// What is said of `relation`, which `held` holds, where the view of the
    /// rule `drawn` is kept, or none, and those of `refused` are not.
    fn message(
        relation: &str,
        held: &Held,
        drawn: Option<&Entity>,
        refused: &[(&Entity, Undrawn)],
    ) -> Option<String> {
        let why = |(rule, why): &(&Entity, Undrawn)| format!("{rule} is not drawn: {}", why.why);
        let aside = !refused.is_empty() && refused.iter().all(|(_, why)| why.aside);
        let how = if aside { "" } else { "read whole, " };
        let whole = || format!("the view the branch holds of {relation} is {how}not drawn");
        let message = match (drawn, held.rules.as_slice()) {
            (Some(_), [_]) => return None,
            (None, [_]) => {
                let whys = refused.iter().map(|(_, why)| why.why.clone());
                format!("{}: {}", whole(), few(whys, "; "))
            }
            (drawn, rules) => {
                let others = rules
                    .iter()
                    .filter(|rule| Some(*rule) != drawn)
                    .map(|rule| format!("`(uninstall {rule})`"));
                let first = match drawn {
                    Some(rule) => format!(
                        "{} rules conclude {relation}, and the view stored last is drawn, \
                         {rule}, for every subject. A read of {relation} as data chooses \
                         among these rules for each subject: the one whose facts were \
                         written last, and this view where they were written together. So \
                         where the rules read different facts it may answer what another \
                         of them says, or a subject this view leaves out. To have one answer, and keep this view alone, {}",
                        rules.len(),
                        few(others, " and ")
                    ),
                    None => format!(
                        "{}. {} rules conclude it: to take one away, {}",
                        whole(),
                        rules.len(),
                        few(others, " or ")
                    ),
                };
                match refused {
                    [] => first,
                    _ => format!("{first}. {}", few(refused.iter().map(why), ". ")),
                }
            }
        };
        Some(message)
    }

    /// That no form beside the rule of `view` is that rule.
    fn another(view: &View) -> Undrawn {
        Error::Refused(format!("what {} is written as is another rule", view.rule)).into()
    }

    /// The shape `form`, one of `view`, compiles to, where it is the rule it is
    /// written beside and the page's policy takes its markup, which it has to
    /// have where the view is `drawn`.
    fn shape(
        relation: &str,
        view: &View,
        form: &Syntax,
        drawn: bool,
        analyzer: &Analyzer,
    ) -> Result<Shaped, Undrawn> {
        let mut refused = another(view);
        for step in crate::compile::compiled_with(form, analyzer.shapes())? {
            let Step::Shaped(shaped) = step else {
                continue;
            };
            let rule = shaped.rule().map(DeductiveRule::this);
            if shaped.name != relation || rule.as_ref() != Some(&view.rule) {
                continue;
            }
            if drawn && !says_html(&shaped.value) {
                refused = Error::Refused("what it concludes is no markup, `:html`".into()).into();
                continue;
            }
            match shaped.templated(analyzer.policies()) {
                Ok(_) => return Ok(*shaped),
                Err(error) => refused = error.into(),
            }
        }
        Err(refused)
    }
}
