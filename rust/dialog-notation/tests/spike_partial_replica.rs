//! A spike: rules about syntax kept in a branch
//! (`dialog_notation::syntax_rules::store`), found by the words of the
//! form being compiled and fetched on demand by a replica that pulled
//! the branch's head and none of its blocks, then run through the driver.
//!
//! A writer installs libraries and pushes to a local S3 server. A reader
//! pulls with `Download::MinimalRanges` and compiles. `Counting` counts
//! its `hydrate::Hydrate` effects: requests for a block it did not hold.
//! Requests issued together for one block each count.
//!
//! What is fetched is asserted two ways. The texts a compile read
//! (`Library::held`) are compared with the entities the writer
//! installed. And where the branch is large enough for its rules to
//! spread over many blocks, a read of every rule's body after the
//! compile still fetches: the other blocks stayed on the remote. On a
//! small branch that second check cannot be made, because every rule is
//! in the one or two blocks a compile fetches.
//!
//! Native only: the S3 server is provisioned natively, as it is for
//! `tests/retract_rule.rs`, and nothing here runs a client on wasm.

#![cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
// The tests commit to a branch nothing else writes.
#![allow(deprecated)]

use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use base58::ToBase58 as _;
use dialog_capability::Provider;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    Cardinality, DialogCorpusError, Entity, Fact, FetchBudget, Relation, Selector, Speculation,
    Statement, Update, Value,
};
use dialog_notation::syntax_rules::store::{self, Library, Verdict, Why, install};
use dialog_notation::syntax_rules::{Expanded, Rules};
use dialog_notation::{Analyzer, Error, Syntax, check, parse};
use dialog_peer::{Peer, Session};
use dialog_remote_s3::helpers::S3Address;
use dialog_repository::helpers::Counting;
use dialog_repository::{Branch, CommitError, Download};
use dialog_storage::provider::storage::VolatileSpace;
use dialog_varsig::Did;
use futures_util::TryStreamExt;

mod support {
    pub mod port;
    pub mod s3;
}
use support::port::{PORT_FORMS, port};

type Env = Counting<Peer<VolatileSpace, Session>>;

/// Another author's library: one rule of `app/tag`, whose expansion is a
/// form of `app/do`.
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

/// A form of `app/do`.
const RETAG: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// Rules of `count` other words, one each.
fn others(count: usize) -> String {
    (0..count)
        .map(|at| {
            format!(
                "(deduce (?f :syntax/expansion `(app/do {{:effect #{{(assert (?x :other/n{at} true))}}}}))\n  \
                 :name :other/r{at}\n  (?f :syntax/form `(other/w{at} ?x)))\n"
            )
        })
        .collect()
}

/// A branch holding `libraries`, each installed in a commit of its own,
/// pushed: its subject, and the entities of each library.
async fn origin(s3: &S3Address, libraries: &[&str]) -> Result<(Did, Vec<Vec<Entity>>)> {
    let (writer, here, subject) = support::s3::joined(s3, None).await?;
    let mut stored = Vec::new();
    for library in libraries {
        let installed = install(library)?;
        stored.push(installed.entities.clone());
        here.transaction()
            .assert(installed)
            .commit()
            .publish()
            .perform(&writer)
            .await?;
    }
    here.push().perform(&writer).await?;
    Ok((subject, stored))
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

/// Read everything kept on each of `entities`, as a compile reads a
/// rule: by entity. How many hold a body.
async fn bodies(branch: &Branch, env: &Env, entities: &[Entity]) -> Result<usize> {
    let mut found = 0;
    for entity in entities {
        let facts = select(branch, env, Selector::new().of(entity.clone())).await?;
        found += usize::from(facts.iter().any(|fact| fact.the.as_str() == store::SOURCE));
    }
    Ok(found)
}

/// What the driver makes of `forms` with the rules `text` writes, as it
/// does today: no store.
async fn written(env: &Env, text: &str, forms: &[Syntax]) -> Result<Vec<Result<Expanded, Error>>> {
    Ok(Rules::read(text)?.expand(forms, env).await?)
}

fn held<'a>(library: &'a Library<'_, Env>) -> BTreeSet<&'a Entity> {
    library.held.keys().collect()
}

/// (a), (b), (e), and an expansion to a word not seen before. The branch
/// holds the fifteen rules of the port with their five claims, the
/// library of `app/tag`, the two rules of `app/greet` and 400 rules of
/// other words.
#[dialog_common::test]
async fn it_compiles_a_form_with_the_rules_of_its_words_alone(s3: S3Address) -> Result<()> {
    let port = port(false);
    let (subject, stored) = origin(&s3, &[&port, TAG, GREET, &others(400)]).await?;
    assert_eq!(stored[0].len(), 20);
    let (env, branch) = replica(&s3, &subject).await?;
    assert_eq!(fetched(&env), 0, "the pull fetched no block of facts");

    // A form of `app/do`: the rules whose patterns apply `app/do`, the
    // rules with no pattern that conclude what those read, and the
    // claims; not the four rules of the words over `app/do`, which are
    // the last four the port writes, and nothing of another library.
    let forms = parse(RETAG)?;
    let mut library = Library::new(&branch, &env);
    let stored_results = library.expand(&forms).await?;
    assert_eq!(held(&library), stored[0][..16].iter().collect());
    assert!(library.set_aside.is_empty() && library.refusing.is_empty());
    assert_eq!(stored_results, written(&env, &port, &forms).await?);
    assert!(stored_results[0].is_ok(), "{stored_results:?}");
    let first = fetched(&env);
    println!(
        "SPIKE app/do: {first} fetch requests, {} index reads, words {:?}, relations {:?}, \
         {} texts held",
        library.lookups,
        library.words,
        library.relations,
        library.held.len(),
    );

    // The driver's own read is of the forms in memory: asked through the
    // replica's env, it fetches nothing, the rule index of the branch
    // not among it.
    library.rules()?.expand(&forms, &env).await?;
    assert_eq!(fetched(&env), first, "the driver's query fetched");

    // (e) The same compile again, by a compile that remembers nothing:
    // every read is of blocks now held.
    let mut again = Library::new(&branch, &env);
    assert_eq!(again.expand(&forms).await?, stored_results);
    assert_eq!(fetched(&env), first, "a second compile fetched");

    // A word whose expansion is a form of another word: the rules of
    // that word are read a round later.
    let (env, branch) = replica(&s3, &subject).await?;
    let forms = parse("(app/tag ?item \"new\")")?;
    let mut library = Library::new(&branch, &env);
    let results = library.expand(&forms).await?;
    assert_eq!(
        held(&library),
        stored[0][..16].iter().chain(&stored[1]).collect()
    );
    let all = format!("{port}{TAG}");
    assert_eq!(results, written(&env, &all, &forms).await?);
    assert!(results[0].is_ok(), "{results:?}");
    println!(
        "SPIKE app/tag: {} fetch requests, {} index reads, words {:?}",
        fetched(&env),
        library.lookups,
        library.words
    );

    // Every form the port is tried on, together: all twenty of the port
    // and nothing else, and what the driver gives from the text.
    let (env, branch) = replica(&s3, &subject).await?;
    let forms: Vec<Syntax> = PORT_FORMS
        .iter()
        .map(|(_, form)| Ok(parse(form)?.remove(0)))
        .collect::<Result<_>>()?;
    let mut library = Library::new(&branch, &env);
    let results = library.expand(&forms).await?;
    assert_eq!(held(&library), stored[0].iter().collect());
    assert_eq!(results, written(&env, &port, &forms).await?);
    assert!(results.iter().all(Result::is_ok));
    println!(
        "SPIKE the port's {} forms: {} fetch requests, {} index reads",
        forms.len(),
        fetched(&env),
        library.lookups
    );
    Ok(())
}

/// (c): two stored rules of one word that disagree are both read, and
/// the form is refused naming both, as it is with the rules as text.
#[dialog_common::test]
async fn it_reads_both_rules_of_a_word_that_disagree(s3: S3Address) -> Result<()> {
    let port = port(false);
    let (subject, stored) = origin(&s3, &[&port, TAG, GREET, &others(400)]).await?;
    let (env, branch) = replica(&s3, &subject).await?;
    let forms = parse("(app/greet ?p)")?;
    let mut library = Library::new(&branch, &env);
    let results = library.expand(&forms).await?;
    assert_eq!(held(&library), stored[2].iter().collect());
    let Err(Error::Several(refused, rules, _)) = &results[0] else {
        bail!("{results:?}");
    };
    assert_eq!(refused, "(app/greet ?p)");
    assert_eq!(rules, &["`greet/hello`", "`greet/hi`"]);
    assert_eq!(
        results,
        written(&env, &format!("{port}{GREET}"), &forms).await?
    );
    println!(
        "SPIKE app/greet: {} fetch requests, {} index reads",
        fetched(&env),
        library.lookups
    );
    Ok(())
}

/// (d): a word no stored rule takes costs one read of the index, which
/// finds nothing: the path from the root to one leaf. No text is read.
/// The driver lets such a form stand, as it does with the rules as
/// text, and the check refuses it as it does today.
#[dialog_common::test]
async fn a_word_no_rule_takes_costs_one_read_of_the_index(s3: S3Address) -> Result<()> {
    let port = port(false);
    let (subject, _) = origin(&s3, &[&port, TAG, GREET, &others(400)]).await?;
    let (env, branch) = replica(&s3, &subject).await?;
    let text = "(app/nobody 1)";
    let forms = parse(text)?;
    let mut library = Library::new(&branch, &env);
    let results = library.expand(&forms).await?;
    assert_eq!(library.lookups, 1);
    assert!(library.held.is_empty());
    assert!(fetched(&env) <= 3, "{} requests", fetched(&env));
    assert_eq!(results, written(&env, &port, &forms).await?);
    let expanded = results[0]
        .as_ref()
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    assert_eq!(expanded.forms, forms);
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, text);
    let refusal = checked.refusals().next().context("a refusal")?;
    println!(
        "SPIKE app/nobody: {} fetch requests, 1 index read; the check says: {}",
        fetched(&env),
        refusal.message
    );
    Ok(())
}

/// (f) and the blocks left on the remote. 4,000 rules of other words are
/// stored beside the port. A cold replica compiles a form of `app/do`
/// with the engine's speculative fetches on (the default budget) and
/// another with them off. Both fetch fewer blocks than reading every
/// rule by entity takes, and after each, reading every rule by entity
/// still fetches: blocks of the other rules stayed on the remote. Nothing on the compile's
/// path asks for a speculative fetch (its reads are plain selects, and
/// the driver's query reads no branch), so the two counts are the same.
#[dialog_common::test]
async fn it_leaves_the_other_rules_on_the_remote_with_hints_on_and_off(
    s3: S3Address,
) -> Result<()> {
    const MANY: usize = 4000;
    let port = port(false);
    let (subject, stored) = origin(&s3, &[&port, &others(MANY)]).await?;
    let all: Vec<Entity> = stored.concat();
    let (cold, there) = replica(&s3, &subject).await?;
    assert_eq!(bodies(&there, &cold, &all).await?, 20 + MANY);
    let every = fetched(&cold);

    let forms = parse(RETAG)?;
    let mut counts = Vec::new();
    for hints in [true, false] {
        let (env, branch) = replica(&s3, &subject).await?;
        if !hints {
            Provider::<Speculation>::execute(&env, ())
                .await
                .set_budget(FetchBudget::ZERO);
        }
        let mut library = Library::new(&branch, &env);
        let results = library.expand(&forms).await?;
        assert!(results[0].is_ok(), "{results:?}");
        assert_eq!(held(&library), stored[0][..16].iter().collect());
        let compiled = fetched(&env);
        assert_eq!(bodies(&branch, &env, &all).await?, 20 + MANY);
        let after = fetched(&env) - compiled;
        println!(
            "SPIKE app/do among {MANY}, hints {hints}: {compiled} fetch requests; every body \
             cold {every}; every body after the compile {after} more"
        );
        assert!(compiled < every);
        assert!(after > 0, "the compile left no block of bodies remote");
        counts.push(compiled);
    }
    assert_eq!(counts[0], counts[1], "hints changed what a compile fetches");
    Ok(())
}

/// A fact of a rule about syntax, written as a peer or an embedder's own
/// statement can write it: recorded as the engine's.
struct Forged(&'static str, Entity, Value);

impl Statement for Forged {
    fn assert(self, update: &mut impl Update) {
        let the: Relation = self.0.parse().expect("an attribute");
        update.record(the, self.1, self.2, Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        let the: Relation = self.0.parse().expect("an attribute");
        update.unrecord(the, self.1, self.2);
    }
}

/// The index and the body are separate facts, and a writer below the
/// commit's check can write one without the other, or a body in a
/// language this build does not know. Each is read and seen. As decided
/// by `store::verdict`, the forms are refused naming the entity; decided
/// the other way, it is set aside and reported and the forms compile as
/// without it.
#[dialog_common::test]
async fn a_rule_that_cannot_be_used_refuses_the_form_or_is_set_aside(s3: S3Address) -> Result<()> {
    let port = port(false);
    let forms = parse(RETAG)?;
    let orphan: Entity = "rule:orphan".parse()?;
    let newer = serde_json::json!({ "format": 1, "language": 2, "rule": "(app/do)" })
        .to_string()
        .into_bytes();
    let newer_entity: Entity = format!(
        "rule:{}",
        Value::Bytes(newer.clone())
            .reference()
            .as_bytes()
            .to_base58()
    )
    .parse()?;
    let do_word = Value::Entity(store::word("app/do")?);
    let cases: [(&str, Vec<Forged>, Entity, Why); 3] = [
        (
            "an index entry and no body",
            vec![Forged(store::TAKES, orphan.clone(), do_word.clone())],
            orphan,
            Why::Absent,
        ),
        (
            "a body in a language this build does not know",
            vec![
                Forged(store::SOURCE, newer_entity.clone(), Value::Bytes(newer)),
                Forged(store::TAKES, newer_entity.clone(), do_word.clone()),
            ],
            newer_entity,
            Why::Language(2),
        ),
        (
            "a rule indexed under a word its text does not apply",
            vec![],
            install(TAG)?.entities[0].clone(),
            Why::Misfiled,
        ),
    ];
    for (what, forged, entity, why) in cases {
        let (writer, here, subject) = support::s3::joined(&s3, None).await?;
        let mut transaction = here.transaction().assert(install(&port)?);
        if forged.is_empty() {
            transaction = transaction.assert(install(TAG)?).assert(Forged(
                store::TAKES,
                entity.clone(),
                do_word.clone(),
            ));
        }
        for fact in forged {
            transaction = transaction.assert(fact);
        }
        transaction.commit().publish().perform(&writer).await?;
        here.push().perform(&writer).await?;

        let (env, branch) = replica(&s3, &subject).await?;
        let mut library = Library::new(&branch, &env);
        let results = library.expand(&forms).await?;
        assert_eq!(library.refusing, [(entity.clone(), why.clone())], "{what}");
        let Err(Error::Refused(refusal)) = &results[0] else {
            bail!("{what}: {results:?}");
        };
        assert!(refusal.contains(&entity.to_string()), "{what}: {refusal}");

        let (env, branch) = replica(&s3, &subject).await?;
        let mut library = Library::new(&branch, &env).deciding(|_| Verdict::SetAside);
        let results = library.expand(&forms).await?;
        assert_eq!(library.set_aside, [(entity, why)], "{what}");
        assert_eq!(results, written(&env, &port, &forms).await?, "{what}");
    }
    Ok(())
}

/// An application's write of a name the index is kept under is refused
/// at the commit, `ReservedRelation`, and writes nothing. What is
/// refused is the plain write; `Forged` above is how the check is passed.
#[dialog_common::test]
async fn an_application_may_not_write_the_index(s3: S3Address) -> Result<()> {
    let (writer, here, _) = support::s3::joined(&s3, None).await?;
    here.transaction()
        .assert(install(TAG)?)
        .commit()
        .publish()
        .perform(&writer)
        .await?;
    for the in [store::SOURCE, store::TAKES, store::CONCLUDES, store::READS] {
        let before = here.revision();
        let committed = here
            .transaction()
            .assert(dialog_query::AttributeStatement {
                the: the.parse()?,
                of: "rule:forged".parse()?,
                is: Value::Entity(store::word("app/do")?),
                cardinality: Some(Cardinality::Many),
            })
            .commit()
            .publish()
            .perform(&writer)
            .await;
        assert!(
            matches!(
                &committed,
                Err(CommitError::Fact(DialogCorpusError::ReservedRelation(said))) if said == the
            ),
            "{the}: {committed:?}"
        );
        assert_eq!(here.revision(), before, "{the}: something was written");
    }
    Ok(())
}

/// Every word a document can write is an entity the index can hold, and
/// two words are two entities.
#[dialog_common::test]
async fn every_word_is_an_entity() -> Result<()> {
    let words = [
        "app/do",
        "app/assert-each",
        "+",
        "-",
        "<=",
        ">",
        "=",
        "!=",
        "*",
        "a.b/c_d",
        "app/do!",
        "list?",
        "naïve/word",
        "%2b",
    ];
    let mut entities = BTreeSet::new();
    for word in words {
        let entity = store::word(word)?;
        println!("SPIKE {word} is indexed under {entity}");
        assert!(entities.insert(entity), "{word}");
    }
    Ok(())
}
