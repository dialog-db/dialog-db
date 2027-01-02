//! `syntax-stored`: the definitions a branch stores, each as the form an
//! author would write. A document asks it as `(?def :syntax ?form)`.
//!
//! ```clj
//! (concept :meta/name :the dialog.meta/name :as any)
//! (query (deduce (?def :my/form* ?form))
//!   (?def :syntax ?form)
//!   (?def :meta/name :todo/toggled))
//! ```
//!
//! | stored | its form |
//! |---|---|
//! | a rule that writes | `(rule premise… (assert FACT) (retract FACT))` |
//! | a rule that concludes | `(rule (deduce FACT) premise…)` |
//! | a macro | the same, over `:syntax-form` |
//! | a view | the form its author wrote, `(view/html (?l :app/list [:h1 ?name]) premise…)` |
//! | a concept | `(concept :todo/title :the app.todo/title :as text)`, one for each short name it has |
//!
//! A stored rule names each relation in full and no variable, so its
//! relations are called by the claims the branch stores and its variables
//! come back as `?0`, `?1`. A form is given only where it says the same
//! definition: its text is read and checked by those claims, as it would be if
//! it were applied, and what comes out has to be stored under the same entity
//! ([`Claims::saves`]). Where the author's spelling does not come to that, or
//! the branch claims none of a relation it names, the form given is the
//! primitive one, `(induce {…})` or `(deduce {…})`, which names every relation
//! in full. Where that does not either, the row is `(refusal "why" (deduce
//! {…}))`: it says what is stored, and that it is not to be written so.
//!
//! A body that does not read, or reads as another definition than the entity
//! it is stored under, was not written by this release or was made up. Its
//! row says so, `(refusal "why")`, so that it can be found and uninstalled, and
//! the rows of the others stand. A definition that is uninstalled is left out,
//! though its body stays.
//!
//! What is said of a definition beside its body, its `@name` and its
//! description, is facts of its entity, and no part of the form.
//!
//! # Asking for some
//!
//! ```clj
//! (?def :syntax `(rule (_ :todo/toggle! _) ... _))
//! ```
//!
//! What follows the backtick is a pattern ([`super::asked`]), read as one of
//! `:syntax-form` is. `_` and `... _` take anything, and a variable takes what
//! stands there: a stored variable and a `_` as well as a constant. `'_` and
//! `'... _` take a `_` and a `...` of the form alone. Parts fit in any order
//! ([`fit`]), without `... _` every one is said, and a relation is found by its
//! short name or its full one. A view is found by either word, `(view/html (_
//! :app/list [:ul ... _]) ... _)` or `(rule (deduce (_ :app/list {:html _})) ... _)`.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::CLAIM_VALUE;
use dialog_corpus::{Entity, Fact as Stored, Relation, Selector, Value};
use dialog_query::definition::syntax::SyntaxRule;
use dialog_query::definition::{Lowered, NamedDefinition};
use dialog_query::error::EvaluationError;
use dialog_query::rule::source::{SourceMap, mapped, maps_at, names_attr};
use dialog_query::rule::statement::{finding_attrs, source_attr};
use dialog_query::supplied::{Facts, Output, Selected, SyntaxStored};
use dialog_query::{DeductiveRule, InductiveRule};
use futures_util::future::{try_join, try_join_all};

use crate::analyze::Analyzer;
use crate::check::check;
use crate::claimed;
use crate::compile::Step;
use crate::pattern::rest_of;
use crate::pattern::{bounded, replaced};
use crate::phase::claim::{Cases, Claim, Type, bare, untyped};
use crate::phase::expand::FORM_WORK;
use crate::phase::primitive::{Definition, Fact, Premise, Selector as Pick, The};
use crate::phase::ranked::placed;
use crate::phase::resolve::firing;
use crate::phase::{
    self, Core, Kind, apply, is_data, keyword, listing, member, option, stated, wrapped,
    written_type,
};
use crate::primitive::{QUASIQUOTE, QUOTE, TYPED};
use crate::supplied::ungathered::ungathered;
use crate::supplied::{asked, html, parts};
use crate::syntax::{Parameters, Syntax};
use crate::syntax_rules;
use crate::view::policy::Policies;
use crate::{Error, data, primitive};

mod fit;
mod kept;
pub(crate) mod written;
use fit::{Member, Rule, Said, Written, ways};
use written::with_ties;

/// How many forms that source maps give are tried for one rule. Each is
/// compiled, to tell whether it is that rule, and a peer may write any number
/// of maps that give another.
const FORMS_TRIED: usize = 16;

/// `syntax-stored`: the definitions stored, read through the query.
#[derive(Debug)]
pub struct Definitions;

impl SyntaxStored for Definitions {
    fn stored<'s>(
        &'s self,
        of: Option<&'s Entity>,
        like: Option<&'s Value>,
        facts: &'s dyn Facts,
    ) -> Selected<'s> {
        Box::pin(async move {
            let wanted = like.map(Wanted::read).transpose()?;
            // How each rule was written is asked for beside the claims, which
            // are waited for anyway. A rule is shown without it: where a map
            // cannot be read, as offline where it was never fetched, the rule
            // is given in its stored names.
            let known = || async {
                let maps = Selector::new().the(names_attr());
                let maps = facts.select(match of {
                    Some(of) => maps.of(maps_at(of)),
                    None => maps,
                });
                let maps = async { Ok(maps.await.unwrap_or_default()) };
                try_join(facts.select(claims()?), maps).await
            };
            let (bodies, (claims, maps)) = match of {
                None => try_join(in_force(None, facts), known()).await?,
                Some(of) if claimed::is_claim(of) => (Vec::new(), known().await?),
                Some(of) => {
                    let bodies = in_force(Some(of), facts).await?;
                    // An entity that is no definition is asked nothing more of.
                    if bodies.is_empty() {
                        return Ok(Vec::new());
                    }
                    (bodies, known().await?)
                }
            };
            let claims = (Claims::of(claims))
                .map_err(|error| EvaluationError::Store(error.to_string()))?
                .with_maps(maps);
            let mut rows = Vec::new();
            let mut read = BTreeSet::new();
            for body in bodies {
                // One definition kept in two layers is one.
                if read.insert((body.of.clone(), body.is.reference())) {
                    match claims.rows(&body, wanted.as_ref()) {
                        Ok(found) => rows.extend(found),
                        // A peer may have stored it, and the others answer.
                        Err(why) => facts.pass_over(body.of.clone(), why).await,
                    }
                }
            }
            for (this, form) in claims.forms() {
                if of.is_none_or(|of| *of == this) {
                    match Wanted::found(wanted.as_ref(), &form, &[], &claims) {
                        Ok(found) => rows.extend(given(&this, &form, found)),
                        Err(why) => facts.pass_over(this, why).await,
                    }
                }
            }
            Ok(rows)
        })
    }
}

/// The bodies of the definitions in force, of `of` alone where it is given. An
/// uninstalled one keeps its body and loses what the engine finds it by, which
/// is read beside the bodies, so that no read waits for another.
async fn in_force(of: Option<&Entity>, facts: &dyn Facts) -> Result<Vec<Stored>, EvaluationError> {
    let the = |the: Relation| {
        let the = Selector::new().the(the);
        facts.select(match of {
            Some(of) => the.of(of.clone()),
            None => the,
        })
    };
    let found = try_join_all(finding_attrs().map(the));
    let (mut bodies, found) = try_join(the(source_attr()), found).await?;
    let found: BTreeSet<Entity> = found.into_iter().flatten().map(|fact| fact.of).collect();
    bodies.retain(|body| found.contains(&body.of));
    Ok(bodies)
}

/// The facts that are claims.
fn claims() -> Result<Selector<Constrained>, EvaluationError> {
    let the: Relation = CLAIM_VALUE
        .parse()
        .map_err(|error| EvaluationError::Store(format!("{CLAIM_VALUE}: {error}")))?;
    Ok(Selector::new().the(the))
}

/// The definitions asked for, `` `(rule (_ :todo/toggle! _) ... _) ``.
struct Wanted {
    /// The pattern as it is written.
    pattern: Syntax,
    /// What it asks for.
    readings: Vec<asked::Asked>,
    /// Its variables.
    names: BTreeSet<String>,
}

impl Wanted {
    /// Whether it asks of the form as it is given, and not of its parts alone.
    fn of_the_form(&self) -> bool {
        let whole = |asked: &asked::Asked| matches!(asked.of, asked::Of::Form(_));
        self.readings.iter().any(whole)
    }

    fn read(value: &Value) -> Result<Wanted, EvaluationError> {
        let read = || {
            let pattern = Syntax::try_from(value)?;
            Ok(Wanted {
                readings: asked::read(&pattern)?,
                names: parts(&pattern),
                pattern,
            })
        };
        read().map_err(|error: Error| EvaluationError::Store(error.to_string()))
    }

    /// What the pattern has a variable for in the definition given as `form`,
    /// for each way it fits: where none is asked for, nothing, once. Fails with
    /// why where there are too many.
    fn found(
        wanted: Option<&Wanted>,
        form: &Syntax,
        rules: &[Rule],
        claims: &Claims,
    ) -> Result<Vec<Value>, String> {
        let Some(wanted) = wanted else {
            return Ok(Vec::from_iter(
                data::map(Vec::<(String, Value)>::new()).ok(),
            ));
        };
        let run = || ways(form, rules, &wanted.readings, &wanted.names, claims);
        bounded(FORM_WORK, run).0.map_err(|()| {
            format!(
                "it fits {} in more ways than a search goes through; say more of its parts",
                wanted.pattern
            )
        })
    }
}

/// The rows of the definition `of`, one for each of `found`.
fn given(of: &Entity, form: &Syntax, found: Vec<Value>) -> Vec<Output> {
    if found.is_empty() {
        return Vec::new();
    }
    let is = form
        .value()
        .unwrap_or_else(|_| Value::String("it has no form".into()));
    let row = |found| {
        vec![
            ("of", Value::Entity(of.clone())),
            ("is", is.clone()),
            ("found", found),
        ]
    };
    found.into_iter().map(row).collect()
}

/// What `form` reads as where the value it is given as is printed, which has
/// one spelling for each number.
fn text(form: &Syntax) -> Option<String> {
    Some(Syntax::try_from(&form.value().ok()?).ok()?.to_string())
}

/// Why a definition is not given as a form, `(refusal "why")`, with what is
/// stored where it can be written.
fn refusal(why: String, stored: Option<Syntax>) -> Syntax {
    let why = Syntax::Constant(Value::String(why));
    let stored = stored.filter(|stored| text(stored).is_some());
    apply("refusal", std::iter::once(why).chain(stored).collect())
}

/// Why the form `stored` is of a definition that no document says: that form,
/// where it can be written, is given beside the reason.
fn unsaved(stored: Option<Syntax>) -> Syntax {
    let why = match stored.as_ref().and_then(text) {
        Some(_) => "this is what is stored, and it can't be saved as shown",
        None => "what is stored here has no form a document can write",
    };
    refusal(why.into(), stored)
}

/// The claims a branch stores.
#[derive(Clone, Debug)]
struct Claims {
    /// What each name means by them.
    analyzer: Analyzer,
    /// The names of each relation, `todo/title` of `app.todo/title`.
    names: BTreeMap<String, BTreeSet<String>>,
    /// Each claim, by its entity.
    stored: Vec<(Entity, Claim)>,
    /// Each claim as a document writes it.
    lines: Vec<Syntax>,
    /// What reads as no claim, by its entity, as a refusal.
    others: BTreeMap<Entity, Syntax>,
    /// How the authors of each rule wrote it, by its entity.
    maps: BTreeMap<Entity, Vec<SourceMap>>,
}

impl Claims {
    /// Those `facts` are, and those that read as none, each of which means
    /// nothing to a name.
    fn of(facts: Vec<Stored>) -> Result<Claims, Error> {
        let mut stored: BTreeMap<(String, Entity), Claim> = BTreeMap::new();
        let mut others: BTreeMap<Entity, Syntax> = BTreeMap::new();
        // A claim whose cases were written in two orders is stored in each.
        let mut each: BTreeMap<(Entity, Entity), Vec<Value>> = BTreeMap::new();
        for fact in facts {
            if let Ok(this) = claimed::entity(&fact.is) {
                each.entry((fact.of, this)).or_default().push(fact.is);
            }
        }
        for ((of, this), values) in each {
            let name = Syntax::Constant(Value::Entity(of.clone()));
            let (Some(name), Some(is)) = (name.as_label(), claimed::settled(values)) else {
                continue;
            };
            match claimed::read(name, &this, &is) {
                Ok(claim) => {
                    stored.insert((name.to_string(), this), claim);
                }
                Err(_) => {
                    // By its relation's name only where it has no other.
                    let named = claimed::kept_under(&is).as_ref() != Some(&of);
                    if named || !others.contains_key(&this) {
                        let why =
                            format!("what is stored as the claim `:{name}` reads as no claim");
                        others.insert(this, refusal(why, None));
                    }
                }
            }
        }
        others.retain(|this, _| !stored.keys().any(|(_, read)| read == this));
        // What is stored was judged where it was written.
        let mut analyzer = Analyzer::new()?.with_policies(Policies::unjudged());
        let mut names: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut by_name: BTreeMap<&str, Vec<Claim>> = BTreeMap::new();
        for ((name, _), claim) in &stored {
            by_name.entry(name).or_default().push(claim.clone());
        }
        for (name, claims) in by_name {
            for claim in &claims {
                let called = names.entry(claim.the.clone()).or_default();
                called.insert(name.to_string());
            }
            analyzer.relations_mut().supply(name, claims);
        }
        Ok(Claims {
            maps: BTreeMap::new(),
            analyzer,
            names,
            lines: stored.values().filter_map(line).collect(),
            others,
            stored: (stored.into_iter())
                .map(|((_, this), claim)| (this, claim))
                .collect(),
        })
    }

    /// The claims `analyzer` knows, for what a form of its own means.
    fn known(analyzer: Analyzer) -> Claims {
        Claims {
            analyzer,
            names: BTreeMap::new(),
            stored: Vec::new(),
            lines: Vec::new(),
            others: BTreeMap::new(),
            maps: BTreeMap::new(),
        }
    }

    /// These, with the source maps that `facts` are. One that does not read is
    /// passed over here, and the branch reports it.
    fn with_maps(mut self, mut facts: Vec<Stored>) -> Claims {
        // Of two, the one whose bytes sort first, on every replica.
        facts.sort_by(|one, other| match (&one.is, &other.is) {
            (Value::Bytes(one), Value::Bytes(other)) => one.cmp(other),
            _ => std::cmp::Ordering::Equal,
        });
        for fact in facts {
            if let (Some(rule), Ok(map)) = (mapped(&fact.of), SourceMap::decode(&fact.is)) {
                self.maps.entry(rule).or_default().push(map);
            }
        }
        self
    }

    /// Each claim as a document writes it, by each name it has. One that does
    /// not read says so.
    fn forms(&self) -> Vec<(Entity, Syntax)> {
        self.stored
            .iter()
            .filter_map(|(this, claim)| Some((this.clone(), line(claim)?)))
            .chain((self.others.iter()).map(|(this, form)| (this.clone(), form.clone())))
            .collect()
    }

    /// The rows of the definition whose body `stored` is. Its form is worked
    /// out where it is asked for alone.
    fn rows(&self, stored: &Stored, wanted: Option<&Wanted>) -> Result<Vec<Output>, String> {
        let of = &stored.of;
        let refused = |error: Error| (refusal(error.to_string(), None), Vec::new());
        let about_syntax = |body: &Value| {
            NamedDefinition::of(body).is_ok_and(|named| named.definition().is_about_syntax())
        };
        let (form, rules) = match &stored.is {
            body if about_syntax(body) => match self.about_syntax(of, body) {
                Ok((form, rule)) => (form, vec![rule]),
                Err(error) => refused(error),
            },
            body @ (Value::Composite(_) | Value::Bytes(_)) => match stored_form(of, body) {
                // What the notation gathers the rows of a view or a premise by
                // is no definition of an author's.
                Ok(_) if gathers(body) => return Ok(Vec::new()),
                Ok(form) => {
                    let form = ungathered(&form).unwrap_or(form);
                    let Ok(shown) = Definition::read(&form) else {
                        let form = unsaved(Some(form));
                        let found = Wanted::found(wanted, &form, &[], self)?;
                        return Ok(given(of, &form, found));
                    };
                    let spelled = spellings(tidy(shown));
                    let mut rules: Vec<Rule> = (spelled.iter())
                        .map(|shown| self.rule(shown, Types::Claimed))
                        .collect();
                    // Its constants in the place of what they are tied to,
                    // which is how an author may write them.
                    rules.extend(
                        (spelled.first().and_then(in_place))
                            .map(|shown| self.rule(&shown, Types::Claimed)),
                    );
                    // What it is given as is asked for only where it fits.
                    let blank = Syntax::Blank;
                    let whole = wanted.is_none_or(Wanted::of_the_form);
                    if !whole && Wanted::found(wanted, &blank, &rules, self)?.is_empty() {
                        return Ok(Vec::new());
                    }
                    (self.form(of, &spelled), rules)
                }
                Err(error) => refused(error),
            },
            value => match self.about_syntax(of, value) {
                Ok((form, rule)) => (form, vec![rule]),
                Err(error) => refused(error),
            },
        };
        let found = Wanted::found(wanted, &form, &rules, self)?;
        Ok(given(of, &form, found))
    }

    /// The form of the rule or the effect `of`, of which each of `spelled` is a
    /// spelling: the first that is saved as the same, one an author writes
    /// before a primitive one.
    fn form(&self, of: &Entity, spelled: &[Definition]) -> Syntax {
        let rules: Vec<Rule> = (spelled.iter())
            .flat_map(|shown| [(shown, Types::Claimed), (shown, Types::Written)])
            .map(|(shown, types)| self.rule(shown, types))
            .collect();
        let mut tried = BTreeSet::new();
        let maps = || self.maps.get(of).into_iter().flatten();
        // A map that says more than the form can hold is read for the rest of it
        // after every other, so that no peer's comes before the author's own.
        let mapped = ([true, false].into_iter())
            .flat_map(|whole| rules.iter().map(move |rule| (whole, rule)))
            .flat_map(|(whole, rule)| maps().map(move |map| (whole, rule, map)))
            .filter_map(|(whole, rule, map)| match (whole, map.ties()) {
                (true, []) => self.as_written(rule, map),
                (true, ties) => with_ties(&self.as_written(rule, map)?, ties),
                (false, []) => None,
                (false, _) => self.as_written(rule, map),
            })
            // Two spellings of the rule often come to one form.
            .filter(|form| tried.insert(form.to_string()))
            .take(FORMS_TRIED);
        let written = mapped.chain(rules.iter().filter_map(Rule::form));
        let viewed = |form: Syntax| [html::view(&form), Some(form)];
        (written.chain(spelled.iter().map(Definition::form)))
            .flat_map(viewed)
            .flatten()
            .find(|form| self.saves(form, of))
            .unwrap_or_else(|| unsaved(spelled.last().map(Definition::form)))
    }

    /// The form of the macro `of`, and its parts.
    fn about_syntax(&self, of: &Entity, value: &Value) -> Result<(Syntax, Rule), Error> {
        let rule = SyntaxRule::read(of, value)
            .map_err(|error| Error::Refused(format!("what is stored under {of}: {error}")))?;
        let told = syntax_rules::told([&rule])?
            .pop()
            .ok_or_else(|| misplaced(of))?;
        let mut core = Core::read(&told)
            .map_err(|(_, error)| error)?
            .ok_or_else(|| misplaced(of))?;
        let when = core.when.iter().map(|member| member.form.clone()).collect();
        let when = crate::phase::fold::as_authored(when).into_iter();
        core.when = when
            .map(|form| phase::Member::at(form, Vec::new()))
            .collect();
        let told = core.form();
        let rule = self.macro_rule(&core);
        let form = (rule.form().into_iter().chain([told.clone()]))
            .find(|form| self.saves_macro(form, of))
            .unwrap_or_else(|| unsaved(Some(told)));
        Ok((form, rule))
    }

    /// Whether a document's `name`, short or in full, is of the relation `the`.
    fn means(&self, name: &str, the: &str) -> bool {
        name == the
            || (self.names.get(the)).is_some_and(|names| names.contains(name))
            || (self.kinds(name)).any(|claim| claim.the == the)
    }

    /// Each claim `name`, with `*` or without, means here.
    fn kinds(&self, name: &str) -> impl Iterator<Item = &Claim> {
        let relations = self.analyzer.relations();
        let starred = relations.claims(&format!("{name}*"));
        relations.claims(name).iter().chain(starred)
    }

    /// The name of a claim, `given` before `pairs`, as `asked` names it.
    fn claim_name(&self, given: &Syntax, pairs: &[Syntax], asked: Option<&str>) -> Syntax {
        let the = pairs.chunks(2).find_map(|pair| match pair {
            [key, Syntax::Reference(the)] if key.as_label() == Some("the") => Some(the),
            _ => None,
        });
        match (asked, the) {
            (Some(asked), Some(the)) if bare(asked) == the => keyword(asked),
            _ => given.clone(),
        }
    }

    /// Whether `pattern` names the relation `on`, which fires an effect.
    fn is_named(&self, pattern: &Syntax, on: &str) -> bool {
        let name = pattern
            .as_label()
            .map(|name| name.trim_end_matches(['!', '*']));
        name.is_some_and(|name| self.means(name, on))
    }

    /// The relations `on`, which fire an effect, as `pattern` names them.
    fn fired_by(&self, on: &BTreeSet<String>, pattern: &Syntax) -> Syntax {
        match on.len() == 1 && on.iter().all(|on| self.is_named(pattern, on)) {
            true => pattern.clone(),
            false => firing(on.clone()),
        }
    }

    /// The type a use of `name` with `marks` gives its value.
    fn kind(&self, name: &str, marks: &str) -> Option<&Type> {
        let star = if marks.contains('*') { "*" } else { "" };
        let claims = self.analyzer.relations().claims(&format!("{name}{star}"));
        claims.first().map(|claim| &claim.value)
    }

    /// The names a form may call the relation `the` by.
    fn names<'a>(&'a self, the: &'a str) -> impl Iterator<Item = &'a str> {
        let names = self.names.get(the).into_iter().flatten();
        names.map(String::as_str).filter(move |name| *name != the)
    }

    /// The name the forms given call the relation `the` by: a short one that
    /// means it alone, or the relation in full.
    fn called<'a>(&'a self, the: &'a str) -> &'a str {
        self.names(the)
            .find(|name| self.analyzer.relations().contested(name).is_none())
            .unwrap_or(the)
    }

    /// Whether the text of `form`, applied where the branch holds these
    /// claims, is stored as the one definition `of`. It is read and checked as
    /// a document is.
    fn saves(&self, form: &Syntax, of: &Entity) -> bool {
        let Some(text) = text(form) else {
            return false;
        };
        let checked = check(&self.analyzer, &text);
        checked.refusals().next().is_none()
            && match checked.steps() {
                [Step::Deduce(rule)] => rule.this() == *of,
                [Step::Induce(rule)] => rule.this() == *of,
                [Step::Shaped(view)] => view.rule().is_some_and(|rule| rule.this() == *of),
                _ => false,
            }
    }

    /// [`saves`](Self::saves), of a macro.
    fn saves_macro(&self, form: &Syntax, of: &Entity) -> bool {
        let read = text(form).and_then(|text| crate::parse(&text).ok());
        let Some([read]) = read.as_deref() else {
            return false;
        };
        syntax_rules::saved(read, &self.lines).is_ok_and(|stored| stored.entity() == of)
    }

    /// The parts of a rule or an effect.
    fn rule(&self, shown: &Definition, types: Types) -> Rule {
        let mut named = Vec::new();
        shown.form().variables(&mut named);
        // A layer that nothing else names is any, `_`. An author who named it
        // has the name back from the map, as of any variable used once.
        let any = |layer: &Syntax| match layer {
            Syntax::Variable(name) => named.iter().filter(|other| *other == name).count() == 1,
            _ => false,
        };
        let fact = |fact: &Fact, role| Member {
            word: None,
            written: self.fact(fact, role, types).and_then(|mut said| {
                if matches!(role, Role::Read) && any(&said.layer) {
                    // A starred read `:in _` is stored with `_` for its layer.
                    // One stored with a variable, by an older build, is
                    // another rule, which the primitive form alone says.
                    if matches!(fact.selector, Pick::Many) {
                        return None;
                    }
                    said.layer = Syntax::Blank;
                }
                Some(Written::Fact(Box::new(said)))
            }),
            primitive: Some(fact.form()),
            together: Vec::new(),
        };
        let premise = |premise: &Premise| match premise {
            Premise::Fact(held) => fact(held, Role::Read),
            premise => Member::plain(premise.form()),
        };
        let unless = |held: &Vec<Premise>| Member::absent(held.iter().map(premise).collect());
        let writes = shown.kind == Kind::Induce;
        let role = if writes { Role::Write } else { Role::Conclude };
        Rule {
            writes,
            on: shown.triggers().map(str::to_string).collect(),
            when: (shown.when.iter().map(premise))
                .chain(shown.unless.iter().map(unless))
                .collect(),
            assert: (shown.assert.iter()).map(|held| fact(held, role)).collect(),
            retract: (shown.retract.iter())
                .map(|held| fact(held, role))
                .collect(),
        }
    }

    /// The parts of a macro, whose facts are written by name.
    fn macro_rule(&self, core: &Core) -> Rule {
        let part = |held: &phase::core::Member, conclude: bool| {
            let Some((Some(of), relation, is)) = phase::fact_parts(&held.form) else {
                return Member::plain(held.form.clone());
            };
            let Some(name) = relation.as_label() else {
                return Member::plain(held.form.clone());
            };
            let marks = name[bare(name).len()..].to_string();
            let name = bare(name);
            let claim = self.analyzer.relations().claims(name).first();
            let layer = phase::applied_layer(&held.form);
            let unsaid = match conclude {
                true => Syntax::Blank,
                false => keyword(primitive::MEMORY),
            };
            Member {
                word: None,
                written: Some(Written::Fact(Box::new(Said {
                    of: of.clone(),
                    the: claim.map_or(name, |claim| &claim.the).to_string(),
                    name: name.to_string(),
                    marks,
                    is,
                    layer: layer.cloned().unwrap_or(unsaid),
                    unsaid: layer.is_none(),
                    kind: claim.map(|claim| claim.value.clone()),
                }))),
                primitive: None,
                together: Vec::new(),
            }
        };
        let when = core.when.iter().map(|held| part(held, false));
        let unless = core
            .unless
            .iter()
            .map(|held| Member::absent(held.iter().map(|held| part(held, false)).collect()));
        Rule {
            writes: false,
            on: BTreeSet::new(),
            when: when.chain(unless).collect(),
            assert: core.assert.iter().map(|held| part(held, true)).collect(),
            retract: Vec::new(),
        }
    }

    /// `(?todo :todo/status ?s :in :session)`: the fact by the short name of
    /// its relation, its layer said where leaving it out says another. `None`
    /// where an author writes no such fact.
    fn fact(&self, fact: &Fact, role: Role, types: Types) -> Option<Said> {
        if fact.deduced.is_some() {
            return None;
        }
        // A read of one value in the layer `_` elects it across every layer,
        // which an author's `:in _` does not: the primitive form alone says it.
        // Whether there is one is the same of either.
        if matches!(role, Role::Read)
            && fact.layer == Syntax::Blank
            && !matches!(fact.selector, Pick::Many)
            && crate::phase::written_type(&fact.is).map_or(&fact.is, |(_, is)| is) != &Syntax::Blank
        {
            return None;
        }
        let (the, is) = match &fact.the {
            The::Attribute(the) => (the, fact.is.clone()),
            The::Entry { domain, key, .. } => {
                let key = match key {
                    Syntax::Constant(Value::String(name)) if member(&reference(name)).is_some() => {
                        Syntax::Constant(Value::String(name.clone()))
                    }
                    key => key.clone(),
                };
                (domain, Syntax::Map(vec![(key, fact.is.clone())]))
            }
            The::Variable(_) => return None,
        };
        let (star, elected) = match fact.selector {
            Pick::One => ("", None),
            Pick::Many => ("*", None),
            Pick::Max => ("*", Some("max")),
            Pick::Min => ("*", Some("min")),
        };
        let layer = fact.layer.as_label();
        let sent = layer == Some(primitive::CHANNEL);
        // Where the claims of several names differ in the type, by one that
        // says the type stored.
        let typed = |name: &&str| match self.kind(name, star) {
            Some(kind) => is != untyped(&is, kind),
            None => false,
        };
        let name = self.called(the);
        let name = match typed(&name) {
            true => name,
            false => self.names(the).find(typed).unwrap_or(name),
        };
        let kind = self.kind(name, star).cloned();
        let is = match (types, &kind) {
            (Types::Claimed, Some(kind)) => untyped(&is, kind),
            _ => is.clone(),
        };
        Some(Said {
            of: fact.of.clone(),
            the: the.clone(),
            name: name.to_string(),
            marks: format!("{star}{}", if sent { "!" } else { "" }),
            is: match elected {
                Some(word) => apply(word, vec![is]),
                None => is,
            },
            unsaid: sent
                || match role {
                    Role::Conclude => fact.layer == Syntax::Blank,
                    Role::Read | Role::Write => layer == Some(primitive::MEMORY),
                },
            layer: fact.layer.clone(),
            kind,
        })
    }
}

/// Whether `body` is a rule the notation makes to count or gather by, which is
/// named for what it is.
fn gathers(body: &Value) -> bool {
    DeductiveRule::restore(body).is_ok_and(|rule| dialog_query::notation::fold::names(&rule))
}

/// The primitive form of the rule or the effect whose body is stored under
/// `of`, which is the definition stored, with the notation's names for the
/// words of it.
pub(crate) fn stored_form(of: &Entity, body: &Value) -> Result<Syntax, Error> {
    let lowered = NamedDefinition::of(body)
        .ok()
        .and_then(|named| named.lower().ok());
    let named = match lowered {
        Some(Lowered::Deduce(rule)) => rule.stored_as(of),
        Some(Lowered::Induce(rule)) => rule.stored_as(of),
        _ => {
            let unread = InductiveRule::restore(body).err();
            let unread = unread.map(|error| error.to_string()).unwrap_or_default();
            return Err(Error::Refused(format!(
                "the body stored under {of} does not read: {unread}"
            )));
        }
    };
    if !named {
        return Err(misplaced(of));
    }
    form_read(of, body)
}

/// [`stored_form`] of a `body` that was read as the rule stored under `of`.
pub(crate) fn form_read(of: &Entity, body: &Value) -> Result<Syntax, Error> {
    let Syntax::Application(kind, operand) = Syntax::try_from(body)? else {
        return Err(Error::Refused(format!("{of} is a rule with no form")));
    };
    let mut parts: Vec<(Syntax, Syntax)> = (operand.terms.into_iter())
        .map(|(key, held)| (keyword(&key), held))
        .collect();
    for item in operand.items {
        match item {
            Syntax::Map(entries) => parts.extend(entries),
            other => {
                return Err(Error::Refused(format!(
                    "{other} is no part of a definition"
                )));
            }
        }
    }
    parts.retain(|(key, _)| member(key) != Some("version"));
    for (key, held) in &mut parts {
        if let (Some("when" | "assert" | "retract"), Syntax::Map(members)) = (member(key), held) {
            for (_, form) in members {
                *form = match wrapped(form, "unless") {
                    // Several that must not hold together.
                    Some(Syntax::Map(facts)) => {
                        let facts = facts.iter().map(|(_, fact)| bare_word(fact));
                        apply("unless", vec![crate::phase::set(facts.collect())])
                    }
                    Some(absent) => apply("unless", vec![bare_word(absent)]),
                    None => bare_word(form),
                };
            }
        }
    }
    Ok(Syntax::Application(
        kind,
        Parameters {
            items: vec![Syntax::Map(parts)],
            terms: Default::default(),
        },
    ))
}

/// `form` with each choice in it as an author writes one, `(#[:open :done] ?s)`,
/// where a definition holds the cases alone, `([:done :open] ?s)`.
fn with_choices(form: &Syntax) -> Syntax {
    if is_data(form) {
        return form.clone();
    }
    let mut form = super::asked::within(form, &with_choices);
    if let Syntax::Application(cases, operand) = &mut form
        && let Syntax::Tuple(items) = &**cases
        && let ([_], true) = (operand.items.as_slice(), operand.terms.is_empty())
        && phase::labels(items).is_some()
    {
        **cases = phase::variant(items.clone());
    }
    form
}

/// `form`, a member of a definition as it is stored, applying a word by the
/// notation's name for it: `claim-one` of `dialog/claim-one`.
pub(super) fn bare_word(form: &Syntax) -> Syntax {
    let mut form = with_choices(form);
    // A tuple a formula is given is held after a quote.
    if let Syntax::Application(input, operand) = &mut form
        && let Some(tuple @ Syntax::Tuple(_)) = wrapped(input, QUOTE)
    {
        let listed = matches!(operand.items.first(), Some(Syntax::Reference(name))
            if phase::arguments::takes_list(name.strip_prefix("dialog/").unwrap_or(name)));
        **input = match listed {
            true => tuple.clone(),
            false => Syntax::Map(vec![(keyword("of"), tuple.clone())]),
        };
    }
    if let Syntax::Application(_, operand) = &mut form
        && let Some(Syntax::Reference(name)) = operand.items.first_mut()
        && let Some(word) = name.strip_prefix("dialog/")
    {
        *name = word.to_string();
    }
    form
}

/// What a fact is in the definition that holds it.
#[derive(Clone, Copy)]
enum Role {
    /// A premise.
    Read,
    /// What a rule concludes.
    Conclude,
    /// What an effect asserts or retracts.
    Write,
}

/// Which types a form writes on its variables and numbers.
#[derive(Clone, Copy)]
enum Types {
    /// Those its claims do not say.
    Claimed,
    /// Each one stored.
    Written,
}

fn misplaced(of: &Entity) -> Error {
    Error::Refused(format!("what is stored under {of} is another definition"))
}

fn reference(name: &str) -> Syntax {
    Syntax::Reference(name.to_string())
}

/// `claim` as a document writes it.
fn line(claim: &Claim) -> Option<Syntax> {
    crate::parse(&claim.line()).ok()?.pop()
}

/// `shown` with each of its terms as a text can say it: a value of several
/// parts written out, a layer without its type, and the variables the engine
/// numbers, `?~0`, named `?0`.
pub(crate) fn tidy(mut shown: Definition) -> Definition {
    let named = parts(&shown.form());
    let given = (named.iter())
        .filter_map(|name| {
            let number = name.strip_prefix('~')?.to_string();
            (!named.contains(&number)).then(|| (name.clone(), Syntax::Variable(number)))
        })
        .collect();
    each_term(&mut shown, &mut |term| {
        *term = replaced(&spelled_out(term), &given);
    });
    // A list is an input under its name alone, but where a formula takes its
    // two arguments in one.
    for premise in &mut shown.when {
        if let Premise::Formula { input, name, .. } = premise
            && matches!(input, Syntax::Tuple(_))
            && !phase::arguments::takes_list(name)
        {
            *input = Syntax::Map(vec![(keyword("of"), input.clone())]);
        }
    }
    let premises = (shown.when.iter_mut()).chain(shown.unless.iter_mut().flatten());
    let read = premises.filter_map(|premise| match premise {
        Premise::Fact(fact) => Some(&mut **fact),
        _ => None,
    });
    for fact in read.chain(&mut shown.assert).chain(&mut shown.retract) {
        if let Some((_, inner)) = written_type(&fact.layer) {
            fact.layer = inner.clone();
        }
    }
    shown
}

/// `each` of the terms of `shown`.
fn each_term(shown: &mut Definition, each: &mut dyn FnMut(&mut Syntax)) {
    fn of(fact: &mut Fact, each: &mut dyn FnMut(&mut Syntax)) {
        for term in [&mut fact.layer, &mut fact.of, &mut fact.is] {
            each(term);
        }
        if let The::Entry { key, .. } = &mut fact.the {
            each(key);
        }
        fact.deduced.iter_mut().for_each(each);
    }
    for premise in (shown.when.iter_mut()).chain(shown.unless.iter_mut().flatten()) {
        match premise {
            Premise::Fact(fact) => of(fact, each),
            Premise::Formula { input, output, .. } | Premise::Resolver { input, output, .. } => {
                each(input);
                each(output);
            }
            Premise::Constraint { left, right, .. } => {
                each(left);
                each(right);
            }
            Premise::Type { of, .. } => each(of),
        }
    }
    for fact in shown.assert.iter_mut().chain(&mut shown.retract) {
        of(fact, each);
    }
}

/// `term` with each constant of several parts written out, `'(text "a")`.
pub(super) fn spelled_out(term: &Syntax) -> Syntax {
    let each = |part: &Syntax| spelled_out(part);
    // A definition holds a value of several parts after a quote.
    if let Some(Ok(value @ Value::Composite(_))) = wrapped(term, "quote").map(Syntax::value) {
        return crate::compile::written(&value);
    }
    match term {
        Syntax::Constant(value @ Value::Composite(_)) => crate::compile::written(value),
        Syntax::Constant(value @ Value::Symbol(_)) => {
            crate::compile::quoted(value).unwrap_or_else(|| term.clone())
        }
        _ if is_data(term) => term.clone(),
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            operand.items.iter_mut().for_each(|item| *item = each(item));
            Syntax::Application(operator.clone(), operand)
        }
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| (key.clone(), each(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(each).collect()),
        other => other.clone(),
    }
}

/// The spellings of `shown`, which may each be saved as the same: the one
/// nearest to what an author writes first, and the one stored last.
fn spellings(shown: Definition) -> Vec<Definition> {
    let mut all = vec![shown];
    for change in [unguarded, ranked, elected] {
        all.extend(change(&all[all.len() - 1]));
    }
    all.reverse();
    (all.into_iter())
        .flat_map(|shown| [bare_sets(&shown), Some(shown)])
        .flatten()
        .flat_map(untagged)
        .collect()
}

/// `shown` with each pattern of a set written without the backtick it stands
/// after in a definition, as an author writes it. `None` where it has none.
fn bare_sets(shown: &Definition) -> Option<Definition> {
    let mut plain = shown.clone();
    each_term(&mut plain, &mut |term| *term = with_bare_sets(term));
    (plain.form() != shown.form()).then_some(plain)
}

fn with_bare_sets(term: &Syntax) -> Syntax {
    if let Some(set) = wrapped(term, QUASIQUOTE).filter(|held| crate::select::is_set(held)) {
        return outside_backtick(set);
    }
    match term {
        _ if is_data(term) => term.clone(),
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            for item in &mut operand.items {
                *item = with_bare_sets(item);
            }
            Syntax::Application(operator.clone(), operand)
        }
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| (key.clone(), with_bare_sets(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(with_bare_sets).collect()),
        other => other.clone(),
    }
}

/// `form`, a part of what stands after a backtick, as it is written where none
/// stands before it: a list and a name are data there only after one.
pub(super) fn outside_backtick(form: &Syntax) -> Syntax {
    match form {
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| (key.clone(), outside_backtick(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(outside_backtick).collect()),
        Syntax::Application(operator, operand)
            if rest_of(form).is_some() || option(form).is_some() =>
        {
            let mut operand = operand.clone();
            for item in &mut operand.items {
                *item = outside_backtick(item);
            }
            Syntax::Application(operator.clone(), operand)
        }
        Syntax::Application(..) if !is_data(form) => apply(QUASIQUOTE, vec![form.clone()]),
        Syntax::Reference(_) if form.as_label().is_none() => apply(QUOTE, vec![form.clone()]),
        other => other.clone(),
    }
}

/// `shown` with each variable of a type in a form after a backtick written
/// bare, as an author writes it: `(text ?x)` there is a form. The type is what
/// another part of the definition says, or else a premise of its own, `(text
/// ?x)`, which the second spelling has. The first is without such a premise
/// where the definition holds one.
fn untagged(shown: Definition) -> Vec<Definition> {
    let mut built = Vec::new();
    each_term(&mut shown.clone(), &mut |term| {
        within_backtick(term, &mut built)
    });
    let said = |premise: &Premise| match premise {
        Premise::Type { of, .. } => {
            let mut held = Vec::new();
            of.variables(&mut held);
            held.iter().any(|name| built.contains(name))
        }
        _ => false,
    };
    if shown.when.iter().any(said) {
        let mut plain = shown.clone();
        plain.when.retain(|premise| !said(premise));
        return vec![plain, shown];
    }
    let mut plain = shown.clone();
    let mut typed = Vec::new();
    each_term(&mut plain, &mut |term| *term = bared(term, &mut typed));
    if typed.is_empty() {
        return vec![shown];
    }
    let mut said = plain.clone();
    for term in typed {
        if let Ok(premise @ Premise::Type { .. }) = Premise::read(&term)
            && !said.when.iter().any(|held| held.form() == term)
        {
            said.when.push(premise);
        }
    }
    vec![plain, said]
}

/// The variables of `term` that stand after a backtick.
fn within_backtick(term: &Syntax, found: &mut Vec<String>) {
    if let Some(form) = wrapped(term, QUASIQUOTE) {
        return form.variables(found);
    }
    match term {
        Syntax::Application(operator, operand) => {
            within_backtick(operator, found);
            for part in operand.items.iter().chain(operand.terms.values()) {
                within_backtick(part, found);
            }
        }
        Syntax::Map(entries) => {
            for (_, value) in entries {
                within_backtick(value, found);
            }
        }
        Syntax::Tuple(items) => items.iter().for_each(|item| within_backtick(item, found)),
        _ => {}
    }
}

/// `term` with the variable alone in the place of each [`TYPED`] one, which
/// `typed` is given as `(text ?x)`.
fn bared(term: &Syntax, typed: &mut Vec<Syntax>) -> Syntax {
    if let Some(inner) = wrapped(term, TYPED) {
        let mut held = Vec::new();
        inner.variables(&mut held);
        return match held.pop() {
            Some(name) => {
                typed.push(inner.clone());
                Syntax::Variable(name)
            }
            None => Syntax::Blank,
        };
    }
    match term {
        Syntax::Application(operator, operand) => {
            let operator = Box::new(bared(operator, typed));
            let mut operand = operand.clone();
            for part in operand.items.iter_mut().chain(operand.terms.values_mut()) {
                *part = bared(part, typed);
            }
            Syntax::Application(operator, operand)
        }
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| (key.clone(), bared(value, typed)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| bared(item, typed)).collect())
        }
        other => other.clone(),
    }
}

/// How many times `shown` names the variable `name`.
fn uses(shown: &Definition, name: &str) -> usize {
    let mut held = Vec::new();
    shown.form().variables(&mut held);
    held.iter().filter(|held| *held == name).count()
}

/// The variable and the value of `(?x = value)`.
fn tie(premise: &Premise) -> Option<(&String, &Syntax)> {
    match premise {
        Premise::Constraint { left, name, right } if name == "=" => match (left, right) {
            (Syntax::Variable(variable), value) | (value, Syntax::Variable(variable)) => {
                Some((variable, value))
            }
            _ => None,
        },
        _ => None,
    }
}

/// `shown` with the constant the premise at `at` ties a variable to in the
/// variable's place.
fn put(shown: &Definition, at: usize) -> Option<Definition> {
    let (name, value) = tie(&shown.when[at])?;
    let given = BTreeMap::from([(name.clone(), value.clone())]);
    let mut put = shown.clone();
    put.when.remove(at);
    each_term(&mut put, &mut |term| *term = replaced(term, &given));
    Some(put)
}

/// Where a premise of `shown` ties a variable that `fits` to a constant.
fn constant(shown: &Definition, fits: impl Fn(&String) -> bool) -> Option<usize> {
    (shown.when.iter()).position(|premise| {
        tie(premise).is_some_and(|(name, value)| {
            (matches!(value, Syntax::Constant(_)) || is_data(value)) && fits(name)
        })
    })
}

/// `shown` with each constant in the place of the variable it is tied to:
/// `None` where it has none.
fn in_place(shown: &Definition) -> Option<Definition> {
    let mut tied = None;
    while let Some(next) = {
        let shown = tied.as_ref().unwrap_or(shown);
        constant(shown, |_| true).and_then(|at| put(shown, at))
    } {
        tied = Some(next);
    }
    tied
}

/// `shown` with the entity it is about in the head, and an elected record as
/// an author writes it: `(?1 :list/last (max ?2 by ?3)) (?1 = cfg:list) (?2 =
/// {:at ?3})` is `(cfg:list :list/last {:at (max ?3)})`. One that picks a value
/// by another is `(max ?2 :by ?3)`. `None` where it has neither.
fn elected(shown: &Definition) -> Option<Definition> {
    let mut plain = shown.clone();
    let about = |shown: &Definition, name: &String| {
        let facts = shown.assert.iter().chain(&shown.retract);
        (facts.map(|fact| &fact.of)).any(|of| matches!(of, Syntax::Variable(held) if held == name))
    };
    while let Some(next) =
        constant(&plain, |name| about(&plain, name)).and_then(|at| put(&plain, at))
    {
        plain = next;
    }
    for at in 0..plain.assert.len() {
        if let Some((word, of)) = pick(&plain.assert[at].is) {
            plain.assert[at].is = apply(&word, vec![of]);
            continue;
        }
        let Some((word, whole, by)) = election(&plain.assert[at].is) else {
            continue;
        };
        let record = (plain.when.iter().enumerate()).find_map(|(at, premise)| match tie(premise) {
            Some((name, Syntax::Map(entries))) if *name == whole => Some((at, entries.clone())),
            _ => None,
        });
        let Some((premise, mut entries)) = record.filter(|_| uses(&plain, &whole) == 2) else {
            // One value picked by another, `(max ?t :by ?at)`.
            let of = Syntax::Variable(whole);
            plain.assert[at].is = match of == Syntax::Variable(by.clone()) {
                true => apply(&word, vec![of]),
                false => apply(&word, vec![of, keyword("by"), Syntax::Variable(by)]),
            };
            continue;
        };
        let by = Syntax::Variable(by);
        // A field gathers for itself, so it says which record is picked only
        // where no other field can differ between them.
        let of = &plain.assert[at].of;
        let apart = (entries.iter()).any(|(_, held)| {
            let mut shown = Vec::new();
            held.variables(&mut shown);
            (shown.into_iter().map(Syntax::Variable)).any(|name| name != by && name != *of)
        });
        let field = entries.iter_mut().find(|(_, value)| *value == by);
        plain.assert[at].is = match field.filter(|_| !apart) {
            Some((_, value)) => {
                *value = apply(&word, vec![by]);
                Syntax::Map(entries)
            }
            None => apply(&word, vec![Syntax::Map(entries), keyword("by"), by]),
        };
        plain.when.remove(premise);
    }
    (plain.form() != shown.form()).then_some(plain)
}

/// `shown` with each choice it ranks ranked as an author writes it, `(?s >
/// :open)`, where a definition ranks the place of its case ([`placed`]). `None`
/// where it ranks none.
fn ranked(shown: &Definition) -> Option<Definition> {
    let mut plain = shown.clone();
    let mut places: BTreeMap<String, (String, Vec<String>)> = BTreeMap::new();
    plain.when.retain(|premise| {
        let form = premise.form();
        let Some((place, of, cases)) = placed(&form) else {
            return true;
        };
        let cases = cases.into_iter().map(str::to_string).collect();
        places.insert(place.to_string(), (of.to_string(), cases));
        false
    });
    if places.is_empty() {
        return None;
    }
    let case = |beside: &Syntax, number: &Syntax| {
        let Syntax::Variable(place) = beside else {
            return None;
        };
        let Syntax::Constant(number) = number else {
            return None;
        };
        let (_, cases) = places.get(place)?;
        let at = match number {
            Value::UnsignedInt(at) => usize::try_from(*at).ok()?,
            Value::SignedInt(at) => usize::try_from(*at).ok()?,
            _ => return None,
        };
        cases.get(at).map(|case| keyword(case))
    };
    for premise in (plain.when.iter_mut()).chain(plain.unless.iter_mut().flatten()) {
        if let Premise::Constraint { left, right, .. } = premise {
            if let Some(case) = case(right, left) {
                *left = case;
            } else if let Some(case) = case(left, right) {
                *right = case;
            }
        }
    }
    // A choice written where the value is read is stored with its cases in the
    // order of their names, and the places say in which they were written.
    let orders: BTreeMap<String, Vec<String>> = places.values().cloned().collect();
    each_term(&mut plain, &mut |term| *term = in_order(term, &orders));
    for premise in (plain.when.iter_mut()).chain(plain.unless.iter_mut().flatten()) {
        let form = premise.form();
        if let (Premise::Type { kind, .. }, Syntax::Application(ordered, _)) =
            (premise, in_order(&form, &orders))
        {
            *kind = *ordered;
        }
    }
    let of = |(place, (of, _)): (&String, &(String, Vec<String>))| {
        (place.clone(), Syntax::Variable(of.clone()))
    };
    let of = places.iter().map(of).collect();
    each_term(&mut plain, &mut |term| {
        *term = by_itself(&replaced(term, &of));
    });
    Some(plain)
}

/// `term` with each choice in it, `(#[:done :open] ?s)`, in the order of
/// `orders` its variable is ranked by.
fn in_order(term: &Syntax, orders: &BTreeMap<String, Vec<String>>) -> Syntax {
    if let Some((cases, of @ Syntax::Variable(name))) = listing(term)
        && let Some(order) = orders.get(name)
        && cases
            .iter()
            .all(|case| order.iter().any(|known| known == case))
    {
        let cases = order.iter().filter(|case| cases.contains(&case.as_str()));
        let kind = Type::Enum(Cases::ranked(cases.cloned()));
        return stated(&kind, of.clone());
    }
    match is_data(term) {
        true => term.clone(),
        false => super::asked::within(term, &|part| in_order(part, orders)),
    }
}

/// `term` with each `(max ?s :by ?s)` in it as `(max ?s)`, which says the same.
fn by_itself(term: &Syntax) -> Syntax {
    match (crate::primitive::listed(term), term.applies()) {
        (Some((of, by)), Some(word)) if of == by => apply(word, vec![of.clone()]),
        _ if is_data(term) => term.clone(),
        _ => super::asked::within(term, &by_itself),
    }
}

/// `(max ?0 as (natural _))`, a pick by its own value that says the type of
/// what it picks, which its concept says: the word, and what it picks.
fn pick(is: &Syntax) -> Option<(String, Syntax)> {
    let word = is.applies().filter(|word| matches!(*word, "max" | "min"))?;
    match is.operand()?.items.as_slice() {
        [of, Syntax::Reference(fits), _] if fits == "as" => Some((word.to_string(), of.clone())),
        _ => None,
    }
}

/// `(max ?0 by ?1)`, whatever type it says of what it picks: the word, and the
/// name of each variable.
fn election(is: &Syntax) -> Option<(String, String, String)> {
    let word = is.applies().filter(|word| matches!(*word, "max" | "min"))?;
    match is.operand()?.items.as_slice() {
        [
            Syntax::Variable(whole),
            Syntax::Reference(key),
            Syntax::Variable(by),
            ..,
        ] if key == "by" => Some((word.to_string(), whole.clone(), by.clone())),
        _ => None,
    }
}

/// `shown` without each `([1 ?n] math-quotient ?0)` the compile puts
/// beside a quotient by `?n`, and with a number that only the quotient reads,
/// `(?1 = 3)`, in its place there. `None` where it has none.
fn unguarded(shown: &Definition) -> Option<Definition> {
    let mut plain = shown.clone();
    let quotient = |premise: &Premise| match premise {
        Premise::Formula {
            input: Syntax::Tuple(parts),
            name,
            output,
        } if name == "math-quotient" => {
            let one = Syntax::Constant(Value::UnsignedInt(1));
            Some((parts.first() == Some(&one), output.clone()))
        }
        _ => None,
    };
    let quotients = shown.when.iter().filter_map(&quotient).count();
    let guards = quotients / 2;
    let mut left = guards;
    plain.when.retain(|premise| match quotient(premise) {
        Some((true, Syntax::Variable(name))) if left > 0 && uses(shown, &name) == 1 => {
            left -= 1;
            false
        }
        _ => true,
    });
    if left == guards {
        return None;
    }
    let divided = |shown: &Definition, name: &String| {
        uses(shown, name) == 2
            && (shown.when.iter()).any(|premise| {
                let mut held = Vec::new();
                premise.form().variables(&mut held);
                quotient(premise).is_some() && held.contains(name)
            })
    };
    while let Some(next) =
        constant(&plain, |name| divided(&plain, name)).and_then(|at| put(&plain, at))
    {
        plain = next;
    }
    Some(plain)
}
