//! A spike: rules about syntax stored in a branch, found by the word of
//! the form being compiled and fetched on demand by a replica that pulled
//! the branch's head and none of its blocks, then run through the driver
//! (`dialog_notation::syntax_rules`).
//!
//! What here is a substitute for a piece that does not exist:
//!
//! - **The stored form of a rule about syntax.** The driver builds its
//!   rules from notation text (`Rules::of`), and nothing stores that text
//!   today: `dialog.rule/source` holds the compiled body of an ordinary
//!   rule. The spike stores each rule and claim as its text under
//!   `spike.syntax.rule/source`, on an entity named by the form
//!   (`Syntax::entity`).
//! - **The index.** `spike.syntax.rule/takes` holds one fact a word a
//!   rule's patterns apply, `spike.syntax.rule/concludes` one fact for the
//!   relation of its author's a rule or a claim concludes, and
//!   `spike.syntax.rule/names` one a relation of its author's a rule
//!   names. They stand for `dialog.`-prefixed facts dialog would write at
//!   install; a test cannot write a reserved name, so these are not
//!   reserved and anyone could write them.
//! - **What a rule concludes and names** is taken from its text by
//!   scanning for keywords ([`relations`]); an install in dialog would
//!   take them from the lowered rule.
//! - **The words of a form** are every word in call position anywhere in
//!   its text ([`words`]), more than the driver asks about.
//! - **The driver's own read** is of forms held in memory, on no branch:
//!   `expand` is given a session of a peer of its own.

#![cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
// The tests commit to a branch nothing else writes.
#![allow(deprecated)]

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Cardinality, Entity, Fact, Relation, Selector, Statement, Update, Value};
use dialog_notation::syntax_rules::{Expanded, Rules, lower};
use dialog_notation::{Analyzer, Error, Syntax, check, read};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, Session};
use dialog_remote_s3::helpers::S3Address;
use dialog_repository::helpers::Counting;
use dialog_repository::{Branch, Download};
use dialog_storage::provider::storage::VolatileSpace;
use dialog_varsig::Did;
use futures_util::TryStreamExt;

mod support {
    pub mod s3;
}

const SOURCE: &str = "spike.syntax.rule/source";
const TAKES: &str = "spike.syntax.rule/takes";
const CONCLUDES: &str = "spike.syntax.rule/concludes";
const NAMES: &str = "spike.syntax.rule/names";

/// The library of `app/do`: two relations of its author's, the two rules
/// that conclude them, and the rule that reads them.
const DO: &str = r#"
(claim (:app.do/assert* any) :app.do.form/assert)
(claim (:app.do/retract* any) :app.do.form/retract)
(deduce (?f :app.do/assert* ?fact) :name :app.do/assert
  (?f :syntax/form `(app/do {:effect #{(assert ?fact) ... ?others} ... ?keys})))
(deduce (?f :app.do/retract* ?fact) :name :app.do/retract
  (?f :syntax/form `(app/do {:effect #{(retract ?fact) ... ?others} ... ?keys})))
(deduce (?f :syntax/induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts}))
  :name :app.do/induce
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/assert* (distinct ?asserts))
  (?f :app.do/retract* (distinct ?retracts)))
"#;

/// The library of `app/tag`, another author's: one rule, whose expansion
/// is a form of `app/do`.
const TAG: &str = r#"
(deduce (?f :syntax/expansion `(app/do {:effect #{(assert (?i :item/tag* ?t))} :when #{(?i :item/seen true)}}))
  :name :app.tag/tag
  (?f :syntax/form `(app/tag ?i ?t)))
"#;

/// Two rules of `app/greet` that conclude different expansions.
const GREET: &str = r#"
(deduce (?f :syntax/expansion `(app/do {:effect #{(assert (?who :greeting/text "hi"))}}))
  :name :greet/hi
  (?f :syntax/form `(app/greet ?who)))
(deduce (?f :syntax/expansion `(app/do {:effect #{(assert (?who :greeting/text "hello"))}}))
  :name :greet/hello
  (?f :syntax/form `(app/greet ?who)))
"#;

/// How many rules of other words the branch also holds.
const OTHERS: usize = 400;

/// Rules of `OTHERS` other words, one each.
fn others() -> String {
    some_others(OTHERS)
}

/// Rules of `count` other words, one each.
fn some_others(count: usize) -> String {
    (0..count)
        .map(|at| {
            format!(
                "(deduce (?f :syntax/expansion `(app/do {{:effect #{{(assert (?x :other/n{at} true))}}}}))\n  \
                 :name :other/r{at}\n  (?f :syntax/form `(other/w{at} ?x)))\n"
            )
        })
        .collect()
}

const RETAG: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// One fact of a relation that holds many values of an entity.
struct Marked(Relation, Entity, Value);

impl Statement for Marked {
    fn assert(self, update: &mut impl Update) {
        update.associate(self.0, self.1, self.2, Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        update.dissociate(self.0, self.1, self.2);
    }
}

fn marked(the: &str, of: &Entity, is: &str) -> Result<Marked> {
    Ok(Marked(
        the.parse()?,
        of.clone(),
        Value::String(is.to_string()),
    ))
}

fn trees(text: &str) -> Result<Vec<Syntax>> {
    read(text)?
        .iter()
        .map(|form| Ok(Syntax::try_from(form)?))
        .collect()
}

/// Every keyword of `text` that names a relation (`:domain/name`), the
/// mark of many values taken off, in the order written. A substitute:
/// see the module.
fn relations(text: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(at) = rest.find(':') {
        let before = rest[..at].chars().next_back();
        rest = &rest[at + 1..];
        let end = rest
            .find(|c: char| !(c.is_alphanumeric() || "._/-!*".contains(c)))
            .unwrap_or(rest.len());
        let token = rest[..end].trim_end_matches(['*', '!']);
        let starts = before.is_none_or(|c| c.is_whitespace() || "({[".contains(c));
        if starts && token.contains('/') && !found.iter().any(|known| known == token) {
            found.push(token.to_string());
        }
        rest = &rest[end..];
    }
    found
}

/// Every word in call position anywhere in `text`. A substitute: see the
/// module.
fn words(text: &str) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut rest = text;
    while let Some(at) = rest.find('(') {
        rest = &rest[at + 1..];
        let end = rest
            .find(|c: char| c.is_whitespace() || "(){}[]\"".contains(c))
            .unwrap_or(rest.len());
        let word = &rest[..end];
        if word.chars().next().is_some_and(char::is_alphabetic) {
            found.insert(word.to_string());
        }
    }
    found
}

/// Store the rules and claims `library` writes, with their index, in one
/// commit. The relations of a library's author's are the ones it claims.
async fn install(
    branch: &Branch,
    session: &Peer<VolatileSpace, Session>,
    library: &str,
) -> Result<Vec<Entity>> {
    let forms = trees(library)?;
    let claimed: BTreeSet<String> = forms
        .iter()
        .filter(|form| form.applies() == Some("claim"))
        .filter_map(|form| relations(&form.to_string()).into_iter().next())
        .collect();
    let mut transaction = branch.transaction();
    let mut stored = Vec::new();
    for form in &forms {
        let text = form.to_string();
        let entity = form.entity()?;
        transaction = transaction.assert(marked(SOURCE, &entity, &text)?);
        let named = relations(&text);
        if let Some(head) = named.first().filter(|head| claimed.contains(*head)) {
            transaction = transaction.assert(marked(CONCLUDES, &entity, head)?);
        }
        if form.applies() != Some("claim") {
            for word in lower::lower(form)?.words {
                transaction = transaction.assert(marked(TAKES, &entity, &word)?);
            }
            for relation in named.iter().filter(|name| claimed.contains(*name)) {
                transaction = transaction.assert(marked(NAMES, &entity, relation)?);
            }
        }
        stored.push(entity);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(stored)
}

/// A replica that pulled the head and holds what it has read since.
struct Replica {
    env: Counting<Peer<VolatileSpace, Session>>,
    branch: Branch,
    /// The text of each rule and claim fetched.
    held: BTreeMap<Entity, String>,
    words: BTreeSet<String>,
    relations: BTreeSet<String>,
    /// Reads of the index, and how many of them found nothing.
    lookups: usize,
    empty: usize,
    /// What was fetched and is no rule in force, and why.
    set_aside: Vec<(Entity, &'static str)>,
}

impl Replica {
    async fn join(s3: &S3Address, subject: &Did) -> Result<Replica> {
        let (peer, branch, _) = support::s3::joined(s3, Some(subject.clone())).await?;
        branch.pull(Download::MinimalRanges).perform(&peer).await?;
        Ok(Replica {
            env: Counting::new(peer),
            branch,
            held: BTreeMap::new(),
            words: BTreeSet::new(),
            relations: BTreeSet::new(),
            lookups: 0,
            empty: 0,
            set_aside: Vec::new(),
        })
    }

    /// Requests for a block this replica did not hold.
    fn fetched(&self) -> u64 {
        self.env.count("hydrate::Hydrate")
    }

    async fn select(&self, selector: Selector<Constrained>) -> Result<Vec<Fact>> {
        Ok(self
            .branch
            .claims()
            .select(selector)
            .to_owned()
            .perform(&self.env)
            .await?
            .try_collect()
            .await?)
    }

    /// The entities the index `the` holds under `key`: one read by value.
    async fn index(&mut self, the: &str, key: &str) -> Result<Vec<Entity>> {
        self.lookups += 1;
        let facts = self
            .select(
                Selector::new()
                    .the(the.parse()?)
                    .is(Value::String(key.to_string())),
            )
            .await?;
        if facts.is_empty() {
            self.empty += 1;
        }
        Ok(facts.into_iter().map(|fact| fact.of).collect())
    }

    /// Fetch `entities` and, for each relation one of them names, every
    /// rule and claim that concludes it, until nothing new is named.
    ///
    /// The text and the index of an entity are separate facts, so either
    /// can be there without the other. An entity with an index entry and
    /// no text, and a rule whose index entries are not exactly the words
    /// its text applies, are set aside: reported, and no rule here. The
    /// facts of one entity are one range, so the check costs no fetch
    /// beyond the one the text takes.
    async fn fetch(&mut self, mut entities: Vec<Entity>) -> Result<()> {
        let mut seen = BTreeSet::new();
        while let Some(entity) = entities.pop() {
            if self.held.contains_key(&entity) || !seen.insert(entity.clone()) {
                continue;
            }
            let facts = self.select(Selector::new().of(entity.clone())).await?;
            let mut source = None;
            let mut takes = BTreeSet::new();
            let mut names = Vec::new();
            for fact in facts {
                match (fact.the.as_str(), fact.is) {
                    (SOURCE, Value::String(text)) => source = Some(text),
                    (TAKES, Value::String(word)) => {
                        takes.insert(word);
                    }
                    (NAMES, Value::String(relation)) => names.push(relation),
                    _ => {}
                }
            }
            let Some(source) = source else {
                self.set_aside.push((entity, "indexed, and has no text"));
                continue;
            };
            let applies: BTreeSet<String> = match trees(&source)?.first() {
                Some(form) if form.applies() != Some("claim") => {
                    lower::lower(form)?.words.into_iter().collect()
                }
                _ => BTreeSet::new(),
            };
            if applies != takes {
                self.set_aside
                    .push((entity, "its index is not the words its text applies"));
                continue;
            }
            for relation in names {
                if self.relations.insert(relation.clone()) {
                    entities.extend(self.index(CONCLUDES, &relation).await?);
                }
            }
            self.held.insert(entity, source);
        }
        Ok(())
    }

    /// Compile `form` with the rules of its words alone: look each word
    /// up, fetch what it finds, expand, and go again while the result
    /// holds a word not looked up yet.
    async fn compile(&mut self, form: &str) -> Result<Result<Expanded, Error>> {
        let (operator, _profile) = test_session_with_peer().await;
        let tree = trees(form)?.remove(0);
        let mut text = form.to_string();
        loop {
            let unasked: Vec<String> = words(&text)
                .into_iter()
                .filter(|word| !self.words.contains(word))
                .collect();
            for word in &unasked {
                self.words.insert(word.clone());
                let found = self.index(TAKES, word).await?;
                self.fetch(found).await?;
            }
            let forms: Vec<Syntax> = self
                .held
                .values()
                .map(|text| Ok(trees(text)?.remove(0)))
                .collect::<Result<_>>()?;
            let rules = Rules::of(&forms)?;
            let result = rules
                .expand(std::slice::from_ref(&tree), &operator)
                .await?
                .remove(0);
            let Ok(expanded) = &result else {
                return Ok(result);
            };
            text = expanded.forms.iter().map(Syntax::to_string).collect();
            if words(&text).iter().all(|word| self.words.contains(word)) {
                return Ok(result);
            }
        }
    }
}

/// What a replica holding every rule makes of `form`.
async fn full(libraries: &[&str], form: &str) -> Result<Result<Expanded, Error>> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read(&libraries.concat())?;
    Ok(rules.expand(&trees(form)?, &operator).await?.remove(0))
}

/// A branch holding the libraries of `app/do`, `app/tag`, `app/greet`
/// and [`OTHERS`] other words, pushed; its subject, and what was stored
/// of each library.
async fn origin(s3: &S3Address) -> Result<(Did, Vec<Vec<Entity>>, String)> {
    let (writer, here, subject) = support::s3::joined(s3, None).await?;
    let others = others();
    let mut stored = Vec::new();
    for library in [DO, TAG, GREET, others.as_str()] {
        stored.push(install(&here, &writer, library).await?);
    }
    here.push().perform(&writer).await?;
    Ok((subject, stored, others))
}

/// What a cold replica fetches to read every rule's text.
async fn every_body(s3: &S3Address, subject: &Did) -> Result<(u64, usize)> {
    let replica = Replica::join(s3, subject).await?;
    let bodies = replica.select(Selector::new().the(SOURCE.parse()?)).await?;
    Ok((replica.fetched(), bodies.len()))
}

/// (a) and (b): a form of `app/do` fetches the library of `app/do` and
/// nothing of the others, and compiles to what a full replica gives. A
/// form of `app/tag`, whose expansion is a form of `app/do`, fetches both.
///
/// "Fetches" is of texts read. Of blocks, this branch is too small to
/// show a saving: its rules fit a few leaves, and the counts printed are
/// about what reading every text costs
/// (`it_fetches_fewer_blocks_than_every_rule_takes` is the larger one).
#[dialog_common::test]
async fn it_fetches_the_rules_of_the_word_compiled_and_no_others(s3: S3Address) -> Result<()> {
    let (subject, stored, others) = origin(&s3).await?;
    let all = [DO, TAG, GREET, others.as_str()];
    let (every, bodies) = every_body(&s3, &subject).await?;
    assert_eq!(bodies, 5 + 1 + 2 + OTHERS);

    let mut replica = Replica::join(&s3, &subject).await?;
    assert_eq!(replica.fetched(), 0, "the pull fetched no block of facts");
    let partial = replica.compile(RETAG).await?;
    let held: BTreeSet<&Entity> = replica.held.keys().collect();
    assert_eq!(held, stored[0].iter().collect(), "the library of app/do");
    assert_eq!(partial, full(&all, RETAG).await?);
    let expanded = partial.map_err(|error| anyhow::anyhow!("{error}"))?;
    assert_eq!(expanded.forms.len(), 1);
    assert_eq!(expanded.forms[0].applies(), Some("induce"));
    println!(
        "SPIKE app/do: fetch requests {} (every body cold: {every}), index reads {} ({} empty), \
         words asked {:?}, relations asked {:?}, texts held {} of {bodies}",
        replica.fetched(),
        replica.lookups,
        replica.empty,
        replica.words,
        replica.relations,
        replica.held.len(),
    );

    let mut replica = Replica::join(&s3, &subject).await?;
    let form = "(app/tag ?item \"new\")";
    let partial = replica.compile(form).await?;
    let held: BTreeSet<&Entity> = replica.held.keys().collect();
    assert_eq!(
        held,
        stored[0].iter().chain(&stored[1]).collect(),
        "the libraries of app/tag and of the word its expansion applies"
    );
    assert_eq!(partial, full(&all, form).await?);
    println!(
        "SPIKE app/tag: fetch requests {} (every body cold: {every}), index reads {} ({} empty), \
         words asked {:?}, texts held {} of {bodies}",
        replica.fetched(),
        replica.lookups,
        replica.empty,
        replica.words,
        replica.held.len(),
    );
    Ok(())
}

/// (c): two rules of one word that disagree are both fetched, and the
/// partial replica refuses the form with the error a full one gives.
#[dialog_common::test]
async fn it_fetches_both_rules_of_a_word_that_disagree(s3: S3Address) -> Result<()> {
    let (subject, stored, others) = origin(&s3).await?;
    let mut replica = Replica::join(&s3, &subject).await?;
    let form = "(app/greet ?p)";
    let partial = replica.compile(form).await?;
    let held: BTreeSet<&Entity> = replica.held.keys().collect();
    assert_eq!(held, stored[2].iter().collect(), "both rules of app/greet");
    let Err(Error::Several(refused, rules, _)) = &partial else {
        bail!("{partial:?}");
    };
    assert_eq!(refused, form);
    assert_eq!(rules, &["`greet/hello`", "`greet/hi`"]);
    assert_eq!(
        partial,
        full(&[DO, TAG, GREET, others.as_str()], form).await?
    );
    println!(
        "SPIKE app/greet: fetch requests {}, index reads {} ({} empty)",
        replica.fetched(),
        replica.lookups,
        replica.empty,
    );
    Ok(())
}

/// (d): a word no rule takes costs one read of the index, which finds
/// nothing, and no text. The driver lets the form stand, as it does with
/// every rule held, and the check refuses it as it does today.
#[dialog_common::test]
async fn a_word_no_rule_takes_costs_one_read_of_the_index(s3: S3Address) -> Result<()> {
    let (subject, _, others) = origin(&s3).await?;
    let mut replica = Replica::join(&s3, &subject).await?;
    let form = "(app/nobody 1)";
    let partial = replica.compile(form).await?;
    assert_eq!((replica.lookups, replica.empty), (1, 1));
    assert!(replica.held.is_empty());
    assert_eq!(
        partial,
        full(&[DO, TAG, GREET, others.as_str()], form).await?
    );
    let expanded = partial.map_err(|error| anyhow::anyhow!("{error}"))?;
    assert_eq!(expanded.forms, trees(form)?);
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, form);
    let refusal = checked.refusals().next().context("a refusal")?;
    println!(
        "SPIKE app/nobody: fetch requests {}, index reads {}, the check says: {}",
        replica.fetched(),
        replica.lookups,
        refusal.message
    );
    Ok(())
}

/// A rule with no pattern, concluding a relation of its author's from
/// another one, is in no word's index. It is found by the relation it
/// concludes, when a rule of the word names that relation.
#[dialog_common::test]
async fn a_rule_with_no_pattern_is_found_by_the_relation_it_concludes(s3: S3Address) -> Result<()> {
    let library = r#"
(claim (:app.set/given* any) :app.set.form/given)
(claim (:app.set/kept* any) :app.set.form/kept)
(deduce (?f :app.set/given* ?fact) :name :app.set/given
  (?f :syntax/form `(app/set #{?fact ... ?others})))
(deduce (?f :app.set/kept* ?fact) :name :app.set/kept
  (?f :app.set/given* ?fact))
(deduce (?f :syntax/induction* `(induce {:when #{(_ :app/go! {})} :assert ?kept :retract #{}}))
  :name :app.set/induce
  (?f :syntax/form `(app/set ?all))
  (?f :app.set/kept* (distinct ?kept)))
"#;
    let form = "(app/set #{(?i :item/name \"a\")})";
    let whole = full(&[library], form).await?;
    println!("SPIKE no pattern, every rule held: {whole:?}");

    let (writer, here, subject) = support::s3::joined(&s3, None).await?;
    let stored = install(&here, &writer, library).await?;
    install(&here, &writer, &others()).await?;
    here.push().perform(&writer).await?;
    let mut replica = Replica::join(&s3, &subject).await?;
    let partial = replica.compile(form).await?;
    let held: BTreeSet<&Entity> = replica.held.keys().collect();
    assert_eq!(held, stored.iter().collect());
    assert_eq!(partial, whole);
    Ok(())
}

/// The index and the text are separate facts, and a peer can write one
/// without the other. An index entry with no text under it, and a rule
/// indexed under a word its text does not apply, are fetched, set aside
/// and reported; the form compiles by the other rules as it would
/// without them.
#[dialog_common::test]
async fn an_index_that_does_not_match_its_rule_is_set_aside(s3: S3Address) -> Result<()> {
    let (writer, here, subject) = support::s3::joined(&s3, None).await?;
    let stored = install(&here, &writer, DO).await?;
    let tag = install(&here, &writer, TAG).await?;
    let orphan: Entity = "form:orphan".parse()?;
    here.transaction()
        .assert(marked(TAKES, &orphan, "app/do")?)
        .assert(marked(TAKES, &tag[0], "app/do")?)
        .commit()
        .publish()
        .perform(&writer)
        .await?;
    here.push().perform(&writer).await?;
    let mut replica = Replica::join(&s3, &subject).await?;
    let partial = replica.compile(RETAG).await?;
    let held: BTreeSet<&Entity> = replica.held.keys().collect();
    assert_eq!(held, stored.iter().collect());
    assert_eq!(partial, full(&[DO], RETAG).await?);
    let mut set_aside = replica.set_aside.clone();
    set_aside.sort();
    let mut expected = vec![
        (orphan, "indexed, and has no text"),
        (
            tag[0].clone(),
            "its index is not the words its text applies",
        ),
    ];
    expected.sort();
    assert_eq!(set_aside, expected);
    Ok(())
}

/// What the by-word read saves in fetches shows only past a few leaves
/// of rules: a branch holding [`MANY`] rules of other words, the form of
/// `app/do` compiled on a cold replica, against reading every text. The
/// result is not compared with a full replica's here: the driver given
/// every one of these rules is what `the_driver_given_every_rule` times.
#[dialog_common::test]
async fn it_fetches_fewer_blocks_than_every_rule_takes(s3: S3Address) -> Result<()> {
    const MANY: usize = 4000;
    let (writer, here, subject) = support::s3::joined(&s3, None).await?;
    let stored = install(&here, &writer, DO).await?;
    let started = std::time::Instant::now();
    install(&here, &writer, &some_others(MANY)).await?;
    println!("SPIKE install of {MANY} rules: {:?}", started.elapsed());
    here.push().perform(&writer).await?;
    let (every, bodies) = every_body(&s3, &subject).await?;
    assert_eq!(bodies, 5 + MANY);
    let mut replica = Replica::join(&s3, &subject).await?;
    replica
        .compile(RETAG)
        .await?
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let held: BTreeSet<&Entity> = replica.held.keys().collect();
    assert_eq!(held, stored.iter().collect());
    println!(
        "SPIKE app/do among {MANY}: fetch requests {} (every body cold: {every}), index reads {}",
        replica.fetched(),
        replica.lookups,
    );
    assert!(replica.fetched() < every);
    Ok(())
}

/// How long the driver takes to build its rules from every rule of a
/// store, by how many there are: what a compile that did not find rules
/// by word would pay before it matched one form.
#[dialog_common::test]
async fn the_driver_given_every_rule() -> Result<()> {
    for count in [50, 100, 200, 400] {
        let text = format!("{DO}{}", some_others(count));
        let started = std::time::Instant::now();
        let rules = Rules::read(&text)?;
        println!(
            "SPIKE Rules::read of {} rules: {:?}",
            rules.lowered().len(),
            started.elapsed()
        );
    }
    Ok(())
}
