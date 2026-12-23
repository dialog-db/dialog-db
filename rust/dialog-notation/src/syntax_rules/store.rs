//! Rules about syntax kept in a branch, and a compile that reads the
//! ones the words of its forms need and no others. A spike
//! (`design/macros/partial-replication.md`): it shows the reads a
//! replica holding none of the branch's blocks makes, and is not the
//! notation's way of installing a rule yet.
//!
//! # What is kept
//!
//! A rule about syntax, and a claim of a relation its author's rules
//! conclude and read, is kept as it was written. On the entity
//! `rule:<reference of the body>`:
//!
//! | Attribute | Value | One for each |
//! |---|---|---|
//! | [`SOURCE`] | bytes: the format, the language and the text | entity |
//! | [`TAKES`] | `word:<operator>` | word a pattern of the rule applies |
//! | [`CONCLUDES`] | `on:<relation>` | relation of its author's it concludes or claims |
//! | [`READS`] | `on:<relation>` | relation of its author's a premise reads |
//!
//! [`install`] works all four out of the text and writes them in one
//! commit. They are under `dialog.`, which an application's write is
//! refused (`dialog_corpus::tree::is_reserved`); they are written as the
//! engine's own, through a statement that records them
//! (`Update::record`), as a rule's storage is. A peer's commit is not
//! checked, so a reader trusts none of them: see [`Why`].
//!
//! # What a compile reads
//!
//! [`Library::expand`] looks each word of its forms up in [`TAKES`],
//! reads each entity found, looks each relation those name up in
//! [`CONCLUDES`], and goes on until nothing new is named. That set goes
//! to [`Rules::of`], and the forms are expanded. Where a result holds a
//! word not looked up yet, its rules are read and the forms are expanded
//! again from the start.
//!
//! Every read is of a range of the branch at its revision, so two
//! replicas at one revision read the same set or fail. Nothing is taken
//! from what a replica happens to hold.

use std::collections::{BTreeMap, BTreeSet};

use base58::ToBase58 as _;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Cardinality, Entity, Fact, Relation, Selector, Statement, Update, Value};
use dialog_query::stream::TryStreamExt as _;
use dialog_repository::Branch;
use serde_json::json;

use super::engine::{Expanded, Rules};
use super::lower;
use crate::live::Reader;
use crate::phase;
use crate::primitive::QUASIQUOTE;
use crate::syntax::Syntax;
use crate::{Error, parse};

/// The body of a rule or a claim: its format, its language and its text.
pub const SOURCE: &str = "dialog.syntax.rule/source";
/// A word a pattern of the rule applies, as [`word`] names it.
pub const TAKES: &str = "dialog.syntax.rule/takes";
/// A relation of its author's a rule concludes or a claim claims.
pub const CONCLUDES: &str = "dialog.syntax.rule/concludes";
/// A relation of its author's a premise of the rule reads.
pub const READS: &str = "dialog.syntax.rule/reads";

/// The format of a body: which fields it has.
pub const FORMAT: u64 = 1;
/// The language a body's text is written in: the pattern language and
/// the bounds a form is matched within. A text is read by the reader of
/// its language, so the number stands outside the text.
pub const LANGUAGE: u64 = 1;

fn refused(what: &str, error: impl std::fmt::Display) -> Error {
    Error::Refused(format!("{what}: {error}"))
}

/// The entity a word is indexed under: `word:` and the word, each byte
/// that is no letter, digit, `.`, `-`, `_` or `/` written `%xx`, so that
/// every word a document can write is an entity.
pub fn word(word: &str) -> Result<Entity, Error> {
    let mut name = String::from("word:");
    for byte in word.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'_' | b'/' => {
                name.push(byte as char);
            }
            other => name.push_str(&format!("%{other:02x}")),
        }
    }
    name.parse()
        .map_err(|error| refused("the entity of a word", error))
}

/// The entity a relation is indexed under, as a rule's storage names
/// one: `on:` and the relation, the mark of many values taken off.
fn on(relation: &str) -> Result<Entity, Error> {
    format!("on:{}", relation.trim_end_matches(['*', '!']))
        .parse()
        .map_err(|error| refused("the entity of a relation", error))
}

/// The body kept of `text` in the language `language`.
fn body(language: u64, text: &str) -> Vec<u8> {
    json!({ "format": FORMAT, "language": language, "rule": text })
        .to_string()
        .into_bytes()
}

/// The entity a body is kept on.
fn named(body: &[u8]) -> Result<Entity, Error> {
    format!(
        "rule:{}",
        Value::Bytes(body.to_vec())
            .reference()
            .as_bytes()
            .to_base58()
    )
    .parse()
    .map_err(|error| refused("the entity of a rule about syntax", error))
}

/// The relations the facts `node` reads or concludes name, outside any
/// template or pattern, but the notation's own.
fn relations(node: &Syntax, found: &mut BTreeSet<String>) {
    match node {
        Syntax::Application(operator, operand) => {
            if node.applies() == Some(QUASIQUOTE) {
                return;
            }
            if let Some((_, relation, _)) = phase::fact_parts(node)
                && let Some(label) = relation.as_label()
                && !label.starts_with("syntax/")
            {
                found.insert(label.trim_end_matches(['*', '!']).to_string());
            }
            relations(operator, found);
            for part in operand.items.iter().chain(operand.terms.values()) {
                relations(part, found);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                relations(key, found);
                relations(value, found);
            }
        }
        Syntax::Tuple(items) => items.iter().for_each(|item| relations(item, found)),
        _ => {}
    }
}

/// Every word applied anywhere in `node`.
pub fn words(node: &Syntax, found: &mut BTreeSet<String>) {
    match node {
        Syntax::Application(operator, operand) => {
            if let Some(word) = node.applies() {
                found.insert(word.to_string());
            }
            words(operator, found);
            for part in operand.items.iter().chain(operand.terms.values()) {
                words(part, found);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                words(key, found);
                words(value, found);
            }
        }
        Syntax::Tuple(items) => items.iter().for_each(|item| words(item, found)),
        _ => {}
    }
}

/// What a rule or claim is indexed by, worked out of its text: the words
/// its patterns apply, the relations it concludes and the ones it reads.
struct Indexed {
    takes: BTreeSet<String>,
    concludes: BTreeSet<String>,
    reads: BTreeSet<String>,
}

impl Indexed {
    fn of(form: &Syntax) -> Result<Indexed, Error> {
        let own = |label: &String| !label.starts_with("syntax/");
        let clean = |label: &String| label.trim_end_matches(['*', '!']).to_string();
        if form.applies() == Some("claim") {
            let claimed = form
                .operand()
                .and_then(|operand| operand.items.first())
                .and_then(|claimed| match claimed {
                    Syntax::Application(relation, _) => relation.as_label(),
                    _ => None,
                })
                .ok_or_else(|| Error::Refused(format!("{form} claims no relation")))?;
            return Ok(Indexed {
                takes: BTreeSet::new(),
                concludes: BTreeSet::from([clean(&claimed.to_string())]),
                reads: BTreeSet::new(),
            });
        }
        let read = lower::read(form, &phase::Rules::prelude())?;
        let concludes: BTreeSet<String> = read
            .concludes
            .iter()
            .filter(|label| own(label))
            .map(clean)
            .collect();
        let mut named = BTreeSet::new();
        relations(form, &mut named);
        Ok(Indexed {
            takes: lower::lower(form)?.words.into_iter().collect(),
            reads: named.difference(&concludes).cloned().collect(),
            concludes,
        })
    }
}

/// The rules about syntax and the claims of a text, as the facts they
/// are kept as: a statement a transaction asserts.
#[derive(Clone, Debug)]
pub struct Installed {
    facts: Vec<(Relation, Entity, Value)>,
    /// The entity each form of the text is kept on, in the order written.
    pub entities: Vec<Entity>,
}

/// The rules about syntax and the claims `library` writes, to keep in a
/// branch. A form that is neither is refused.
pub fn install(library: &str) -> Result<Installed, Error> {
    let mut facts = Vec::new();
    let mut entities = Vec::new();
    let attribute = |name: &str| -> Result<Relation, Error> {
        name.parse()
            .map_err(|error| refused("an attribute of a rule about syntax", error))
    };
    for form in parse(library)? {
        let indexed = Indexed::of(&form)?;
        let body = body(LANGUAGE, &form.to_string());
        let entity = named(&body)?;
        facts.push((attribute(SOURCE)?, entity.clone(), Value::Bytes(body)));
        for taken in &indexed.takes {
            facts.push((
                attribute(TAKES)?,
                entity.clone(),
                Value::Entity(word(taken)?),
            ));
        }
        for relation in &indexed.concludes {
            facts.push((
                attribute(CONCLUDES)?,
                entity.clone(),
                Value::Entity(on(relation)?),
            ));
        }
        for relation in &indexed.reads {
            facts.push((
                attribute(READS)?,
                entity.clone(),
                Value::Entity(on(relation)?),
            ));
        }
        entities.push(entity);
    }
    Ok(Installed { facts, entities })
}

impl Statement for Installed {
    fn assert(self, update: &mut impl Update) {
        for (the, of, is) in self.facts {
            update.record(the, of, is, Cardinality::Many);
        }
    }

    fn retract(self, update: &mut impl Update) {
        for (the, of, is) in self.facts {
            update.unrecord(the, of, is);
        }
    }
}

/// Why an entity the index led to is no rule a compile can use.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Why {
    /// It is indexed and holds no body.
    Absent,
    /// Its body is not what its entity names.
    Renamed,
    /// Its body is not one this build reads.
    Unread,
    /// Its body is in a language this build does not know.
    Language(u64),
    /// Its index is not what its text says: the words its patterns
    /// apply, the relations it concludes and the ones it reads.
    Misfiled,
}

/// What a compile does about such an entity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// The forms being compiled are refused, naming it.
    Refuse,
    /// It is left out and reported, and the forms compile without it.
    SetAside,
}

/// What a compile does about an entity that is no rule it can use, for
/// each reason. The one place that decides it.
///
/// Refusing keeps two builds from compiling one form differently, and
/// lets any peer that can write stop a word with one fact. Setting aside
/// is the opposite trade.
pub fn verdict(_why: &Why) -> Verdict {
    Verdict::Refuse
}

/// The rules about syntax of a branch that the forms compiled so far
/// needed, and what reading them cost.
pub struct Library<'a, E> {
    branch: &'a Branch,
    env: &'a E,
    decide: fn(&Why) -> Verdict,
    /// The text of each rule and claim read.
    pub held: BTreeMap<Entity, String>,
    /// The words and the relations looked up.
    pub words: BTreeSet<String>,
    /// The relations looked up.
    pub relations: BTreeSet<String>,
    /// How many reads of the index were made.
    pub lookups: usize,
    /// What was read and left out, and why.
    pub set_aside: Vec<(Entity, Why)>,
    /// What was read and refuses the forms, and why.
    pub refusing: Vec<(Entity, Why)>,
    /// Every entity read, used or not.
    read: BTreeSet<Entity>,
}

impl<'a, E: Reader> Library<'a, E> {
    /// No rule read yet.
    pub fn new(branch: &'a Branch, env: &'a E) -> Self {
        Library {
            branch,
            env,
            decide: verdict,
            held: BTreeMap::new(),
            words: BTreeSet::new(),
            relations: BTreeSet::new(),
            lookups: 0,
            set_aside: Vec::new(),
            refusing: Vec::new(),
            read: BTreeSet::new(),
        }
    }

    /// Decide what an unusable entity does by `decide` in place of
    /// [`verdict`].
    pub fn deciding(mut self, decide: fn(&Why) -> Verdict) -> Self {
        self.decide = decide;
        self
    }

    async fn select(&self, selector: Selector<Constrained>) -> Result<Vec<Fact>, Error> {
        let facts = self
            .branch
            .claims()
            .select(selector)
            .to_owned()
            .perform(self.env)
            .await
            .map_err(|error| refused("reading the rules about syntax", error))?;
        facts
            .try_collect()
            .await
            .map_err(|error| refused("reading the rules about syntax", error))
    }

    /// The entities indexed under `key` by `the`: one read by value.
    async fn index(&mut self, the: &str, key: Entity) -> Result<Vec<Entity>, Error> {
        self.lookups += 1;
        let the = the
            .parse()
            .map_err(|error| refused("an attribute of a rule about syntax", error))?;
        let facts = self
            .select(Selector::new().the(the).is(Value::Entity(key)))
            .await?;
        Ok(facts.into_iter().map(|fact| fact.of).collect())
    }

    /// The text `entity` holds, where it is a rule or claim this build
    /// can use, with the relations it names.
    fn usable(entity: &Entity, facts: Vec<Fact>) -> Result<(String, Indexed), Why> {
        let mut source = None;
        let mut filed = Indexed {
            takes: BTreeSet::new(),
            concludes: BTreeSet::new(),
            reads: BTreeSet::new(),
        };
        for fact in facts {
            match (fact.the.as_str(), fact.is) {
                (SOURCE, Value::Bytes(bytes)) => source = Some(bytes),
                (TAKES, Value::Entity(key)) => {
                    filed.takes.insert(key.to_string());
                }
                (CONCLUDES, Value::Entity(key)) => {
                    filed.concludes.insert(key.to_string());
                }
                (READS, Value::Entity(key)) => {
                    filed.reads.insert(key.to_string());
                }
                _ => {}
            }
        }
        let bytes = source.ok_or(Why::Absent)?;
        if named(&bytes).ok().as_ref() != Some(entity) {
            return Err(Why::Renamed);
        }
        let body: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| Why::Unread)?;
        if body["format"].as_u64() != Some(FORMAT) {
            return Err(Why::Unread);
        }
        match body["language"].as_u64() {
            Some(LANGUAGE) => {}
            Some(other) => return Err(Why::Language(other)),
            None => return Err(Why::Unread),
        }
        let text = body["rule"].as_str().ok_or(Why::Unread)?.to_string();
        let form = match parse(&text).map(|mut forms| (forms.len(), forms.pop())) {
            Ok((1, Some(form))) => form,
            _ => return Err(Why::Unread),
        };
        let says = Indexed::of(&form).map_err(|_| Why::Unread)?;
        let keys = |names: &BTreeSet<String>, key: fn(&str) -> Result<Entity, Error>| {
            names
                .iter()
                .filter_map(|name| key(name).ok())
                .map(|entity| entity.to_string())
                .collect::<BTreeSet<String>>()
        };
        if keys(&says.takes, word) != filed.takes
            || keys(&says.concludes, on) != filed.concludes
            || keys(&says.reads, on) != filed.reads
        {
            return Err(Why::Misfiled);
        }
        Ok((text, says))
    }

    /// Read `entities` and, for each relation one of them concludes or
    /// reads, every rule and claim that concludes it, until nothing new
    /// is named.
    async fn fetch(&mut self, mut entities: Vec<Entity>) -> Result<(), Error> {
        while let Some(entity) = entities.pop() {
            if !self.read.insert(entity.clone()) {
                continue;
            }
            let facts = self.select(Selector::new().of(entity.clone())).await?;
            match Self::usable(&entity, facts) {
                Ok((text, says)) => {
                    for relation in says.concludes.iter().chain(&says.reads) {
                        if self.relations.insert(relation.clone()) {
                            entities.extend(self.index(CONCLUDES, on(relation)?).await?);
                        }
                    }
                    self.held.insert(entity, text);
                }
                Err(why) => match (self.decide)(&why) {
                    Verdict::Refuse => self.refusing.push((entity, why)),
                    Verdict::SetAside => self.set_aside.push((entity, why)),
                },
            }
        }
        Ok(())
    }

    /// Read the rules of each of `words` not looked up yet, and what
    /// they need. Whether any word was new.
    pub async fn take(&mut self, words: &BTreeSet<String>) -> Result<bool, Error> {
        let new: Vec<String> = words.difference(&self.words).cloned().collect();
        for taken in &new {
            self.words.insert(taken.clone());
            let found = self.index(TAKES, word(taken)?).await?;
            self.fetch(found).await?;
        }
        Ok(!new.is_empty())
    }

    /// The driver's rules, of what was read.
    pub fn rules(&self) -> Result<Rules, Error> {
        let mut forms = Vec::new();
        for text in self.held.values() {
            forms.extend(parse(text)?);
        }
        Rules::of(&forms)
    }

    /// What the rules kept in the branch make of each of `forms`.
    ///
    /// The error is a read that failed: nothing is compiled then, by the
    /// rules held or any others. A form's own refusal is its entry.
    pub async fn expand(
        &mut self,
        forms: &[Syntax],
    ) -> Result<Vec<Result<Expanded, Error>>, Error> {
        let mut named = BTreeSet::new();
        for form in forms {
            words(form, &mut named);
        }
        loop {
            self.take(&named).await?;
            if let Some((entity, why)) = self.refusing.first() {
                let refusal = format!(
                    "the rule about syntax {entity} cannot be used ({why:?}), and a form of a \
                     word it is kept under is compiled by no other rules without it"
                );
                return Ok(forms
                    .iter()
                    .map(|_| Err(Error::Refused(refusal.clone())))
                    .collect());
            }
            let results = self.rules()?.expand(forms, self.env).await?;
            let mut after = named.clone();
            for expanded in results.iter().flatten() {
                for form in &expanded.forms {
                    words(form, &mut after);
                }
            }
            if after.is_subset(&self.words) {
                return Ok(results);
            }
            named = after;
        }
    }
}
