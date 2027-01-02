//! A view another program wrote, drawn from what the branch holds.
//!
//! A view is stored as one rule ([`super::stored`]), and a program that never
//! read its form is answered its value by it, whole. To draw it, and to
//! change only what changed of it, takes which parts are markup and which are
//! read. The rule says that: each level of rows is a gather in it. So a program
//! that asks for a view it does not know turns the stored rule back into the
//! form an author writes ([`ungathered`](crate::supplied::ungathered)) and
//! compiles that.
//!
//! A peer writes what it likes, so what a stored rule comes to is trusted for
//! nothing. The form counts only where it compiles to the very rule it was made
//! of, which the rule's entity, a hash of it, says; and its markup is held to
//! the policy of the page that asks, as a form written there is. One that fails
//! either is said so in a warning, and the view is answered whole, as the
//! engine answers the rule.

use dialog_corpus::{Entity, Value};

use crate::phase::primitive::{Definition, Premise};
use crate::supplied::stored::{form_read, tidy};
use crate::supplied::ungathered::compiled;
use crate::syntax::Syntax;

/// The rule that `body` was read as, stored under `rule`, as the form a page
/// compiles, and the relations it reads. `None` where its value is no record or
/// list written out, which no page draws in parts.
pub(crate) fn form_of(rule: &Entity, body: &Value) -> Option<(Syntax, Vec<String>)> {
    let form = form_read(rule, body).ok()?;
    let form = compiled(&form).unwrap_or(form);
    let shown = tidy(Definition::read(&form).ok()?);
    let [concluded] = shown.assert.as_slice() else {
        return None;
    };
    // One that reads nothing says its value in the one condition it has.
    let says = |value: &Syntax| matches!(value, Syntax::Map(_) | Syntax::Tuple(_));
    let tied = |premise: &Premise| match premise {
        Premise::Constraint { left, name, right } => {
            name == "=" && *left == concluded.is && says(right)
        }
        _ => false,
    };
    if !says(&concluded.is) && !shown.when.iter().any(tied) {
        return None;
    }
    let form = shown.form();
    let reads = crate::analyze::read_attributes(&form);
    Some((form, reads))
}

pub(crate) use from_branch::{drawn, known};

mod from_branch {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use dialog_corpus::{Entity, Relation, Selector, Standing, Value};
    use dialog_query::rule::statement::{derives_attr, on_entity, source_attr};
    use dialog_query::stream::TryStreamExt as _;
    use dialog_repository::{Branch, Entry, RuleError};
    use futures_util::future::{try_join, try_join_all};

    use crate::analyze::{read_attributes, read_values};
    use crate::live::Reader;
    use crate::phase::claim::{Claim, Type};
    use crate::phase::compile::Lowers;
    use crate::syntax::Syntax;
    use crate::view::answering::Answering;
    use crate::view::kept;
    use crate::view::shape::{Shaped, reached, says_html, selected};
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
        /// The rules it holds of the relations found.
        pub(crate) held: BTreeSet<Entity>,
        /// The relations it looked for, found or not.
        pub(crate) asked: Vec<String>,
    }

    /// What the branch holds of one relation a view concludes.
    struct Held {
        /// The rules that conclude it and may be drawn, the one stored last
        /// first.
        views: Vec<View>,
        /// Every rule that concludes it.
        rules: Vec<Entity>,
        /// Whether a select of the document asks for it, and so draws it: a
        /// form that says no markup is no view of it.
        drawn: bool,
    }

    /// A view as the branch holds it.
    struct View {
        /// The entity of its rule.
        rule: Entity,
        /// The form it is compiled by, and the relations that reads. Refused
        /// where a read answers nothing by the rule.
        form: Result<Arc<(Syntax, Vec<String>)>, Undrawn>,
    }

    /// Why a view is not drawn.
    #[derive(Clone)]
    struct Undrawn {
        why: String,
        /// Whether its rule is set aside, so that a read answers nothing by it.
        aside: bool,
        /// Whether it is a rule that builds nothing in parts, and so no view.
        plain: bool,
    }

    /// Why a view whose rule a read sets aside is not drawn.
    fn aside(reason: &dyn std::fmt::Display) -> Undrawn {
        Undrawn {
            why: format!("its rule was set aside, and a read answers nothing by it: {reason}"),
            aside: true,
            plain: false,
        }
    }

    impl From<Error> for Undrawn {
        fn from(error: Error) -> Self {
            Undrawn {
                why: error.to_string(),
                aside: false,
                plain: false,
            }
        }
    }

    /// The rule stored under `entity`, one of `bodies`, which `entity` is a
    /// hash of. What it concludes is for the caller to ask: the branch finds a
    /// rule by what is written beside it, which a peer may write.
    fn body<E>(entity: &Entity, bodies: &[Read], within: &Within<'_, E>) -> Option<kept::Stored> {
        bodies.iter().find_map(|body| {
            kept::stored(entity, &body.is, within.rules, || {
                within.branch.rule_of(entity, &body.is).ok()
            })
        })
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
        /// The form of that view where it is not compiled yet, with the
        /// relations it reads that may not be settled.
        left: Option<(&'a Syntax, Vec<&'a str>)>,
        /// Why that view is not drawn.
        why: Option<Undrawn>,
        /// The views before it, each with why.
        refused: Vec<(&'a Entity, Undrawn)>,
        /// Whether other rules answer beside the list or record it came to,
        /// or it is a rule that builds nothing in parts, so that a page reads
        /// what the rules say, as any read does.
        shared: bool,
    }

    impl<'a> Open<'a> {
        fn new(relation: &'a str, held: &'a Held, found: &'a BTreeMap<String, Held>) -> Self {
            let mut open = Open {
                relation,
                held,
                at: 0,
                left: None,
                why: None,
                refused: Vec::new(),
                shared: false,
            };
            open.look(found);
            open
        }

        /// Have the form of the view it is at to compile.
        fn look(&mut self, found: &'a BTreeMap<String, Held>) {
            let Some(view) = self.held.views.get(self.at) else {
                return;
            };
            match &view.form {
                Ok(read) => {
                    let (form, reads) = &**read;
                    let reads = reads.iter().map(String::as_str);
                    let open = reads.filter(|read| found.contains_key(*read));
                    self.left = Some((form, open.collect()));
                }
                Err(why) => self.why = Some(why.clone()),
            }
        }

        /// Give up the view it is at, which reads itself through others.
        fn circles(&mut self) {
            self.left = None;
            let said = "it reads itself through the views it reads";
            self.why = Some(Error::Refused(said.into()).into());
        }

        /// Have `analyzer` keep the shape of the first view that is drawn, and
        /// say which: `None` while a form waits for a relation of `open`, and
        /// `Some(None)` where no view is, or where what it builds is no view and
        /// other rules answer beside it.
        ///
        /// A form waits for what it reads and for nothing else.
        fn settle(
            &mut self,
            found: &'a BTreeMap<String, Held>,
            open: &BTreeMap<&'a str, Open<'a>>,
            analyzer: &mut Analyzer,
            lowers: Lowers,
        ) -> Option<Option<&'a Entity>> {
            while let Some(view) = self.held.views.get(self.at) {
                if let Some((form, mut reads)) = self.left.take() {
                    while reads.last().is_some_and(|read| !open.contains_key(read)) {
                        reads.pop();
                    }
                    if !reads.is_empty() {
                        self.left = Some((form, reads));
                        return None;
                    }
                    match shape(self.relation, view, form, self.held.drawn, analyzer, lowers) {
                        Ok(shaped) if !shaped.is_view() && self.held.rules.len() > 1 => {
                            self.shared = true;
                            return Some(None);
                        }
                        Ok(shaped) => {
                            analyzer.keep_shape(&shaped);
                            return Some(Some(&view.rule));
                        }
                        // A rule that builds nothing in parts is no view:
                        // what reads it is answered by it as by any rule.
                        // One stored before it may be a view, and is drawn.
                        Err(why) => {
                            let plain = is_plain(view, form, analyzer);
                            self.why = Some(Undrawn { plain, ..why });
                        }
                    }
                }
                let why = self.why.take().unwrap_or_else(|| another(view));
                self.refused.push((&view.rule, why));
                self.at += 1;
                self.look(found);
            }
            // Where no rule of it is a view, a page fails to draw none.
            self.shared = self.refused.iter().all(|(_, why)| why.plain);
            Some(None)
        }
    }

    impl Held {
        /// The relations each view reads.
        fn reads(&self) -> impl Iterator<Item = &Vec<String>> {
            let forms = self.views.iter().filter_map(|view| view.form.as_ref().ok());
            forms.map(|read| &read.1)
        }

        /// Draw no view that a read is not answered by: one whose rule is of
        /// `out`, those the engine leaves out.
        fn set_aside(&mut self, out: &BTreeMap<Entity, RuleError>) {
            for view in &mut self.views {
                if let Some(reason) = out.get(&view.rule) {
                    view.form = Err(aside(reason));
                }
            }
        }
    }

    /// What one check reads the views of.
    struct Within<'a, E> {
        branch: &'a Branch,
        /// The rules the document uninstalls.
        gone: &'a BTreeSet<&'a Entity>,
        /// Where the rules that are read go.
        rules: &'a kept::ReadRules,
        env: &'a E,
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
        let read = kept::ReadRules::new();
        let within = Within {
            branch,
            gone: &gone,
            rules: &read,
            env,
        };
        let walked = walk(analyzer, asked, &selects, &own, &within);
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
                held: BTreeSet::new(),
                asked: asked_for,
            }));
        }
        let draws = |tree: &Syntax| matches!(tree.applies(), Some("concept" | crate::syntax::ASK));
        let whole = |tree: &Syntax| tree.applies() == Some("concept") || selected(tree).is_some();
        let only_draws = trees.iter().all(draws) && checked.analyzed().iter().all(whole);
        let (mut with, said) = read.within(|| kept_by(&found, analyzer, only_draws));
        let said = said
            .into_iter()
            .filter_map(|(relation, message)| {
                let at = *asked.get(&relation)?;
                Some(Diagnostic::warned(None, vec![Segment::Item(at)], message))
            })
            .collect();
        let none = BTreeMap::new();
        let reads = with.shapes().iter();
        let reads = reads.map(|(of, shaped)| (of.clone(), reached(shaped.stored_reads(), &none)));
        let reads = reads.collect();
        with.relations_mut().draw(reads);
        Ok(Some(Known {
            analyzer: Some(with),
            said,
            held: found.into_values().flat_map(|held| held.rules).collect(),
            asked: asked_for,
        }))
    }

    /// What the branch holds of each relation of `asked`, at the form of the
    /// document that asks for it, and of each that a view of those says it
    /// reads and its rule reads; with every relation looked for.
    async fn walk<E: Reader>(
        analyzer: &Analyzer,
        mut asked: BTreeMap<String, usize>,
        selects: &BTreeSet<String>,
        own: &BTreeSet<&str>,
        within: &Within<'_, E>,
    ) -> Result<(BTreeMap<String, Held>, BTreeMap<String, usize>), Error> {
        let mut found: BTreeMap<String, Held> = BTreeMap::new();
        let mut next = asked.clone();
        while !next.is_empty() {
            let asking = std::mem::take(&mut next);
            let read = asking.keys().map(|of| held(of, within));
            let read = try_join_all(read);
            // What is read next: how much the least form that reads it reads,
            // and the document's form that asks.
            let mut wanted: BTreeMap<String, (usize, usize)> = BTreeMap::new();
            for ((relation, at), held) in asking.iter().zip(read.await?) {
                let Some(mut held) = held else {
                    continue;
                };
                held.drawn = selects.contains(relation);
                for reads in held.reads() {
                    let new = reads.iter().filter(|read| {
                        !asked.contains_key(*read)
                            && may_be_drawn(analyzer, read)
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

    /// Whether a value `relation` holds may be one a view builds: a record or a
    /// list, or any, as its claims say, where there is one.
    fn may_be_drawn(analyzer: &Analyzer, relation: &str) -> bool {
        let claims = analyzer.relations().kept_under(relation);
        let built = |claim: &&Claim| !matches!(claim.value(), Type::Word(_) | Type::Enum(_));
        !crate::phase::fold::is_folded(relation) && (claims.is_empty() || claims.iter().any(built))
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

    /// What the branch holds of `relation` but the rules that are gone: `None`
    /// where no other rule that concludes it may be drawn.
    async fn held<E: Reader>(
        relation: &str,
        within: &Within<'_, E>,
    ) -> Result<Option<Held>, Error> {
        let Within {
            branch, gone, env, ..
        } = *within;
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
        // A rule whose body was taken away answers nothing.
        let bodies = rules.iter().map(|rule| {
            let body = Selector::new().the(source_attr()).of(rule.of.clone());
            facts(branch, body, env)
        });
        let bodies = try_join_all(bodies).await?;
        let mut standing = Vec::new();
        let mut views = Vec::new();
        for (read_as, bodies) in rules.into_iter().zip(bodies) {
            if bodies.is_empty() {
                continue;
            }
            let rule = read_as.of;
            standing.push(rule.clone());
            let form = match body(&rule, &bodies, within) {
                None => Err(aside(&RuleError::Forged)),
                Some(stored) if !stored.concludes.contains(&on) => {
                    Err(aside(&"it concludes another relation"))
                }
                Some(stored) => match stored.form {
                    Some(form) => Ok(form),
                    None => continue,
                },
            };
            views.push(View { rule, form });
        }
        Ok((!views.is_empty()).then_some(Held {
            views,
            rules: standing,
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

    /// `analyzer` with the shape of the view of each relation of `found`, and
    /// what there is to say of them ([`keep`]). `only_draws` says that the
    /// document asks for views, each whole, and writes nothing.
    ///
    /// To find that a view can be lowered takes as long as all the rest, and
    /// one that is placed in another is lowered again in that. So where nothing
    /// but the views it draws is made of them, those are lowered alone. Where one
    /// of them cannot be, each is, those before the ones that place them: what
    /// is then refused is the view at fault, and another of its relation may
    /// take its place.
    fn kept_by(
        found: &BTreeMap<String, Held>,
        analyzer: &Analyzer,
        only_draws: bool,
    ) -> (Analyzer, BTreeMap<String, String>) {
        if only_draws {
            let mut with = analyzer.clone();
            let said = keep(found, &mut with, Lowers::Later);
            let mut drawn = found.iter().filter(|(_, held)| held.drawn);
            let lowered = drawn.all(|(relation, _)| {
                let shaped = with.shapes().get(relation);
                shaped.is_none_or(|shaped| shaped.lowerable().is_ok())
            });
            if lowered {
                return (with, said);
            }
        }
        let mut with = analyzer.clone();
        let said = keep(found, &mut with, Lowers::Now);
        (with, said)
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
    fn keep(
        found: &BTreeMap<String, Held>,
        analyzer: &mut Analyzer,
        lowers: Lowers,
    ) -> BTreeMap<String, String> {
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
                match one.settle(found, &open, analyzer, lowers) {
                    Some(_) if one.shared => {}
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

    /// Whether `form`, one of `view`, came to the rule it is written beside
    /// with no shape ([`kept::is_plain`]), as `{:name ?name :age ?age}` of two
    /// facts does: a rule another view reads, and none itself.
    fn is_plain(view: &View, form: &Syntax, analyzer: &Analyzer) -> bool {
        kept::is_plain(&view.rule, form, analyzer.shapes())
    }

    /// That the form of `view` is another rule than the one it was made of.
    fn another(view: &View) -> Undrawn {
        let why = format!("no form of a view is the rule {}", view.rule);
        Error::Refused(why).into()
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
        lowers: Lowers,
    ) -> Result<Shaped, Undrawn> {
        let mut refused = another(view);
        for shaped in kept::compiled(&view.rule, form, analyzer.shapes(), lowers)? {
            if shaped.name != relation {
                continue;
            }
            if drawn && !says_html(&shaped.value) {
                refused = Error::Refused("what it concludes is no markup, `:html`".into()).into();
                continue;
            }
            match shaped.templated(analyzer.policies()) {
                Ok(_) => return Ok(shaped),
                Err(error) => refused = error.into(),
            }
        }
        Err(refused)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::view::kept::tests::views;
        use crate::view::policy::for_unit_tests::policies;
        use crate::view::shape::UNLOWERED;

        const PAGE: &str = "app.board/page";
        const LIST: &str = "app.list/view";

        /// The list view that says `said`, and the page that places it, each
        /// as a branch holds it.
        fn held(said: &str) -> Result<[View; 2], Error> {
            let text = format!(
                r#"
                (concept :board/name :the app.board/name :as text)
                (concept :list/board :the app.list/board :as entity)
                (concept :list/name :the app.list/name :as text)
                (concept :board/page :the app.board/page :as {{:html any}})
                (concept :list/view :the app.list/view :as {{:html any}})
                (view/html (?l :list/view [:section [:b "{said}"] ?ln]) (?l :list/name ?ln))
                (view/html (?b :board/page [:main [:h1 ?bn] [:div ... (distinct ?list)]])
                  (?b :board/name ?bn) (?l :list/board ?b) (?l :list/view {{:html ?list}}))
                "#
            );
            let (forms, shapes) = views(&text, Lowers::Later)?;
            let view = |form: &Syntax, name: &str| View {
                rule: shapes[name].rule().expect("a rule").this(),
                form: Ok(Arc::new((form.clone(), read_attributes(form)))),
            };
            Ok([view(&forms[0], LIST), view(&forms[1], PAGE)])
        }

        fn holds(views: Vec<View>, drawn: bool) -> Held {
            let rules = views.iter().map(|view| view.rule.clone()).collect();
            Held {
                views,
                rules,
                drawn,
            }
        }

        /// Only the page is lowered at first. Where it cannot be, for a view it
        /// places, that view is the one refused, and the one stored before it
        /// is drawn in its place.
        #[test]
        fn it_draws_the_view_before_one_that_cannot_be_lowered() -> Result<(), Error> {
            let [newer, page] = held(UNLOWERED)?;
            let [older, _] = held("older")?;
            let (bad, good) = (newer.rule.clone(), older.rule.clone());
            let found = BTreeMap::from([
                (PAGE.to_string(), holds(vec![page], true)),
                (LIST.to_string(), holds(vec![newer, older], false)),
            ]);
            let analyzer = Analyzer::new()?.with_policies(policies());

            // Lowered later, the newer one is taken, and the page fails.
            let mut later = analyzer.clone();
            keep(&found, &mut later, Lowers::Later);
            let rule = |with: &Analyzer, of: &str| with.shapes()[of].rule().map(|rule| rule.this());
            assert_eq!(rule(&later, LIST), Some(bad.clone()));
            assert!(later.shapes()[PAGE].lowerable().is_err());

            for only_draws in [true, false] {
                let (with, said) = kept_by(&found, &analyzer, only_draws);
                assert_eq!(rule(&with, LIST), Some(good.clone()));
                assert!(with.shapes()[PAGE].lowerable().is_ok());
                assert_eq!(said.keys().collect::<Vec<_>>(), [LIST]);
                let why = format!("{bad} is not drawn: ");
                assert!(said[LIST].contains(&why), "{}", said[LIST]);
                assert!(said[LIST].contains(UNLOWERED), "{}", said[LIST]);
            }
            Ok(())
        }

        /// A form that compiles to a plain rule, but not to the one it is
        /// written beside, is still said.
        #[test]
        fn it_says_a_form_that_comes_to_another_plain_rule() -> Result<(), Error> {
            let analyzer = Analyzer::new()?.with_policies(policies());
            let text = |of: &str| {
                "(concept :b/a :the app.b/a :as text) (concept :b/b :the app.b/b :as text) (concept :b/c :the app.b/c :as {:n text}) (rule (deduce (?p :b/c {:n ?n})) (?p OF ?n))".replace("OF", of)
            };
            let rule = |of: &str| {
                let checked = crate::compiler::check(&analyzer, &text(of));
                let step = checked.steps().iter().find_map(|s| match s {
                    Step::Deduce(r) => Some(r.rule.clone()),
                    _ => None,
                });
                step.expect("a rule")
            };
            let (one, two) = (rule(":b/a"), rule(":b/b"));
            let form = crate::view::synced::form_of(&one.this(), &one.stored()).expect("a form");
            let form = Arc::new(form);
            for (beside, said_of) in [(one.this(), 0), (two.this(), 1), (one.this(), 0)] {
                let view = View {
                    rule: beside,
                    form: Ok(form.clone()),
                };
                let found = BTreeMap::from([("app.b/c".to_string(), holds(vec![view], false))]);
                let (_, said) = kept_by(&found, &analyzer, true);
                assert_eq!(said.len(), said_of, "{said:?}");
            }
            Ok(())
        }
    }
}
