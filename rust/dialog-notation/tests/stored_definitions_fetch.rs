//! An experiment for `design/macros/stored-definitions-design.md`: what
//! a replica that holds no block fetches to read the rules of one word,
//! by where their bodies lie.
//!
//! A writer commits `count` rules and pushes to a local S3 server.
//! Sixteen take the word `app/do`; each of the others takes a word of
//! its own. A rule is the facts the design stores for one: a body of
//! 301 to 703 bytes (the sizes `stored_definitions_design.rs` measures)
//! and four facts of entities. The facts are written under `design.`
//! names as long as the `dialog.` names they stand for, since a test
//! cannot write under `dialog.`; a key is as long, and lies in the tree
//! as it would.
//!
//! Two layouts are measured on the same rules:
//!
//! - *by entity*: the index gives the rules of the word
//!   (`design.rule/takes`), and each body is read on its own entity,
//!   which is a hash, so the bodies lie apart;
//! - *under the word*: a copy of each body is also a fact of the word's
//!   entity (`design.word/rule`), so the bodies of one word lie
//!   together and are read as one range.
//!
//! A third layout is the one the design proposes once a rule about
//! syntax is one definition:
//!
//! - *by definition*: the index gives the definitions of the word
//!   (`design.rule/takes` on a `syntax:` entity), each definition's own
//!   facts say its name and the rule it lists (`design.syntax/rule`,
//!   `design.meta/name`), and each body is read on its rule's entity.
//!   A definition's entity is a hash too, so definitions lie apart
//!   from one another and from their bodies. It is measured a second
//!   time with the definition's entity beginning with its word, so
//!   that the definitions of one word lie together.
//!
//! A reader pulls with `Download::MinimalRanges` and reads. `Counting`
//! counts its `hydrate::Hydrate` effects: requests for a block it did
//! not hold.
//!
//! Every test prints lines that start `DESIGN`; the document cites them.
//!
//! Run: `cargo test -p dialog-notation --features integration-tests --test stored_definitions_fetch -- --nocapture --test-threads=1`.
//!
//! Native only: the S3 server is provisioned natively, and what is
//! counted is blocks, which do not differ in the browser.

#![cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
// The tests commit to a branch nothing else writes.
#![allow(deprecated)]

use anyhow::Result;
use base58::ToBase58 as _;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Cardinality, Entity, Fact, Relation, Selector, Statement, Update, Value};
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

type Env = Counting<Peer<VolatileSpace, Session>>;

const SOURCE: &str = "design.rule/source";
const CONCLUSION: &str = "design.rule/conclusion";
const DERIVES: &str = "design.rule/derives";
const READS: &str = "design.rule/reads";
const TAKES: &str = "design.rule/takes";
const UNDER: &str = "design.word/rule";
const LISTS: &str = "design.syntax/rule";
const NAME: &str = "design.meta/name";

/// The rules of the word a compile asks for.
const OF_THE_WORD: usize = 16;

/// The sizes of the bodies, in turn.
const SIZES: [usize; 4] = [301, 385, 485, 703];

/// One fact.
struct Stored(&'static str, Entity, Value);

impl Statement for Stored {
    fn assert(self, update: &mut impl Update) {
        let the: Relation = self.0.parse().expect("an attribute");
        update.associate(the, self.1, self.2, Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        let the: Relation = self.0.parse().expect("an attribute");
        update.dissociate(the, self.1, self.2);
    }
}

/// Bytes no two rules share, from `seed`.
fn noise(seed: u64, length: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

/// A rule: its entity, the word it takes and its body.
struct Rule {
    this: Entity,
    word: Entity,
    body: Vec<u8>,
}

fn rules(count: usize) -> Vec<Rule> {
    (0..count)
        .map(|at| Rule {
            this: entity(&format!("rule:{}", noise(at as u64 + 1, 32).to_base58())),
            word: if at % (count / OF_THE_WORD) == 0 {
                entity("word:app/do")
            } else {
                entity(&format!("word:other/w{at}"))
            },
            body: noise(at as u64 + 7919, SIZES[at % SIZES.len()]),
        })
        .collect()
}

/// A branch holding `rules`, with a copy of each body under its word
/// where `under`, pushed: its subject.
async fn origin(s3: &S3Address, rules: &[Rule], under: bool) -> Result<Did> {
    let (writer, here, subject) = support::s3::joined(s3, None).await?;
    let mut transaction = here.transaction();
    for rule in rules {
        let this = || rule.this.clone();
        transaction = transaction
            .assert(Stored(SOURCE, this(), Value::Bytes(rule.body.clone())))
            .assert(Stored(
                CONCLUSION,
                this(),
                Value::Entity(entity(
                    "concept:9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin",
                )),
            ))
            .assert(Stored(
                DERIVES,
                this(),
                Value::Entity(entity("on:syntax/expansion")),
            ))
            .assert(Stored(
                READS,
                this(),
                Value::Entity(entity("on:syntax/form")),
            ))
            .assert(Stored(TAKES, this(), Value::Entity(rule.word.clone())));
        if under {
            transaction = transaction.assert(Stored(
                UNDER,
                rule.word.clone(),
                Value::Bytes(rule.body.clone()),
            ));
        }
    }
    transaction.commit().publish().perform(&writer).await?;
    here.push().perform(&writer).await?;
    Ok(subject)
}

/// The entity of the definition that lists the rule at `at`. Where
/// `by_word`, the entity begins with the word the rule takes, so the
/// definitions of one word lie together.
fn definition(at: usize, rule: &Rule, by_word: bool) -> Entity {
    let hash = noise(at as u64 + 100_003, 32).to_base58();
    if by_word {
        let word = rule.word.to_string();
        let word = word.strip_prefix("word:").unwrap_or(&word);
        entity(&format!("syntax:{word}/{hash}"))
    } else {
        entity(&format!("syntax:{hash}"))
    }
}

/// A branch holding `rules`, each the one rule of a definition that
/// holds the index fact, a name and the list of its rules, pushed: its
/// subject.
async fn origin_by_definition(s3: &S3Address, rules: &[Rule], by_word: bool) -> Result<Did> {
    let (writer, here, subject) = support::s3::joined(s3, None).await?;
    let mut transaction = here.transaction();
    for (at, rule) in rules.iter().enumerate() {
        let of = || definition(at, rule, by_word);
        transaction = transaction
            .assert(Stored(
                SOURCE,
                rule.this.clone(),
                Value::Bytes(rule.body.clone()),
            ))
            .assert(Stored(LISTS, of(), Value::Entity(rule.this.clone())))
            .assert(Stored(TAKES, of(), Value::Entity(rule.word.clone())))
            .assert(Stored(
                NAME,
                of(),
                Value::Entity(entity(&format!("name:app/n{at}"))),
            ));
    }
    transaction.commit().publish().perform(&writer).await?;
    here.push().perform(&writer).await?;
    Ok(subject)
}

/// The bodies of the rules of `app/do`, found by the index of
/// definitions: how many, and the requests after the index was read,
/// after each definition's own facts were, and after the bodies were.
async fn by_definition(branch: &Branch, env: &Env) -> Result<(usize, u64, u64, u64)> {
    let found = select(
        branch,
        env,
        Selector::new()
            .the(relation(TAKES))
            .is(Value::Entity(entity("word:app/do"))),
    )
    .await?;
    let indexed = fetched(env);
    let mut listed = Vec::new();
    for fact in &found {
        let named = select(
            branch,
            env,
            Selector::new().of(fact.of.clone()).the(relation(NAME)),
        )
        .await?;
        assert_eq!(named.len(), 1);
        listed.extend(
            select(
                branch,
                env,
                Selector::new().of(fact.of.clone()).the(relation(LISTS)),
            )
            .await?,
        );
    }
    let defined = fetched(env);
    let mut bodies = 0;
    for fact in &listed {
        let Value::Entity(rule) = &fact.is else {
            anyhow::bail!("a definition lists an entity");
        };
        let read = select(
            branch,
            env,
            Selector::new().of(rule.clone()).the(relation(SOURCE)),
        )
        .await?;
        bodies += read.len();
    }
    Ok((bodies, indexed, defined, fetched(env)))
}

/// A replica of `subject` that pulled its head and holds no block.
async fn replica(s3: &S3Address, subject: &Did) -> Result<(Env, Branch)> {
    let (peer, branch, _) = support::s3::joined(s3, Some(subject.clone())).await?;
    branch.pull(Download::MinimalRanges).perform(&peer).await?;
    Ok((Counting::new(peer), branch))
}

fn fetched(env: &Env) -> u64 {
    env.count("hydrate::Hydrate")
}

async fn select(branch: &Branch, env: &Env, selector: Selector<Constrained>) -> Result<Vec<Fact>> {
    Ok(branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(env)
        .await?
        .try_collect()
        .await?)
}

fn relation(name: &str) -> Relation {
    name.parse().expect("an attribute")
}

/// The bodies of the rules of `app/do`, found by the index and read one
/// entity at a time: how many, and the requests after the index was
/// read and after the bodies were.
async fn by_entity(branch: &Branch, env: &Env) -> Result<(usize, u64, u64)> {
    let found = select(
        branch,
        env,
        Selector::new()
            .the(relation(TAKES))
            .is(Value::Entity(entity("word:app/do"))),
    )
    .await?;
    let indexed = fetched(env);
    let mut bodies = 0;
    for fact in &found {
        let read = select(
            branch,
            env,
            Selector::new().of(fact.of.clone()).the(relation(SOURCE)),
        )
        .await?;
        bodies += read.len();
    }
    Ok((bodies, indexed, fetched(env)))
}

/// The bodies of the rules of `app/do`, read as the facts of the word.
async fn under_the_word(branch: &Branch, env: &Env) -> Result<(usize, u64)> {
    let found = select(
        branch,
        env,
        Selector::new()
            .of(entity("word:app/do"))
            .the(relation(UNDER)),
    )
    .await?;
    Ok((found.len(), fetched(env)))
}

/// Every body, read one entity at a time.
async fn every(branch: &Branch, env: &Env, rules: &[Rule]) -> Result<u64> {
    for rule in rules {
        select(
            branch,
            env,
            Selector::new().of(rule.this.clone()).the(relation(SOURCE)),
        )
        .await?;
    }
    Ok(fetched(env))
}

async fn measure(s3: &S3Address, count: usize) -> Result<()> {
    let rules = rules(count);
    let bytes: usize = rules.iter().map(|rule| rule.body.len()).sum();
    for under in [false, true] {
        let layout = if under { "under the word" } else { "by entity" };
        let subject = origin(s3, &rules, under).await?;

        let (cold, there) = replica(s3, &subject).await?;
        let all = every(&there, &cold, &rules).await?;

        let (env, branch) = replica(s3, &subject).await?;
        let (bodies, indexed, read) = by_entity(&branch, &env).await?;
        assert_eq!(bodies, OF_THE_WORD);
        let after = every(&branch, &env, &rules).await? - read;
        println!(
            "DESIGN fetch {count} rules ({bytes} bytes of bodies), stored {layout}: read by entity: \
             {indexed} requests for the index, {read} with the {bodies} bodies; every body cold \
             {all}; every body after {after} more"
        );

        if under {
            let (env, branch) = replica(s3, &subject).await?;
            let (bodies, read) = under_the_word(&branch, &env).await?;
            assert_eq!(bodies, OF_THE_WORD);
            println!(
                "DESIGN fetch {count} rules, stored {layout}: read under the word: {read} \
                 requests for the {bodies} bodies"
            );
        }
    }

    for by_word in [false, true] {
        let layout = if by_word {
            "by definition, its entity beginning with its word"
        } else {
            "by definition"
        };
        let subject = origin_by_definition(s3, &rules, by_word).await?;
        let (env, branch) = replica(s3, &subject).await?;
        let (bodies, indexed, defined, read) = by_definition(&branch, &env).await?;
        assert_eq!(bodies, OF_THE_WORD);
        println!(
            "DESIGN fetch {count} rules, stored {layout}: {indexed} requests for the index, \
             {defined} with the {OF_THE_WORD} definitions' own facts, {read} with the {bodies} bodies"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_fetches_the_rules_of_one_word_among_400(s3: S3Address) -> Result<()> {
    measure(&s3, 400).await
}

#[dialog_common::test]
async fn it_fetches_the_rules_of_one_word_among_4000(s3: S3Address) -> Result<()> {
    measure(&s3, 4000).await
}
