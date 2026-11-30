//! The formulas the engine declares and a crate of dialog's own supplies,
//! `notation/read` and the resolver `notation/analyze`: each is asked in
//! a premise query through the implementation the environment holds, a
//! premise asking one where none is held fails the query naming it, a
//! rule holding one is refused when it is compiled and leaves nothing
//! on the branch, a row that breaks its declaration fails the query, and
//! a resolver that reads facts through the environment is followed by a
//! subscription as a scan is. Storage is read on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Composite, Entity, Fact, Selector, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::error::{EvaluationError, TypeError};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::supplied::{
    Facts, NotationAnalyze, NotationAnalyzeQuery, NotationRead, NotationReadQuery, Output,
    READ_CACHE_CAPACITY, Selected, supply_analyze, supply_read,
};
use dialog_query::{
    ConceptDescriptor, DeductiveRule, DeductiveRuleDescriptor, FormulaQuery, InductiveRule,
    Parameters, Premise, Proposition, ResolverQuery, Term, the,
};
use futures_util::TryStreamExt as _;

use crate::helpers::test_repo;
use crate::rules::source_attr;
use crate::{Branch, Repository};

/// A reader that takes each word of a text for a form: its place, the
/// word as its tree, and where it is on the one line.
#[derive(Debug)]
struct Words;

impl NotationRead for Words {
    fn read(&self, text: &str) -> Result<Vec<Output>, EvaluationError> {
        let mut rows = Vec::new();
        let mut from = 0;
        for (at, word) in text.split_whitespace().enumerate() {
            let start = text[from..].find(word).map_or(from, |offset| from + offset);
            from = start + word.len();
            rows.push(vec![
                ("at", Value::UnsignedInt(at as u128)),
                ("tree", Value::String(word.into())),
                ("start-line", Value::UnsignedInt(0)),
                ("start-character", Value::UnsignedInt(start as u128)),
                ("end-line", Value::UnsignedInt(0)),
                ("end-character", Value::UnsignedInt(from as u128)),
            ]);
        }
        Ok(rows)
    }
}

/// A reader whose row breaks its declaration as it is told to.
#[derive(Debug)]
enum Broken {
    Mistyped,
    Undeclared,
    Missing,
}

impl NotationRead for Broken {
    fn read(&self, _: &str) -> Result<Vec<Output>, EvaluationError> {
        let range = || {
            vec![
                ("start-line", Value::UnsignedInt(0)),
                ("start-character", Value::UnsignedInt(0)),
                ("end-line", Value::UnsignedInt(0)),
                ("end-character", Value::UnsignedInt(0)),
            ]
        };
        let mut row = range();
        match self {
            Broken::Mistyped => row.extend([
                ("at", Value::String("first".into())),
                ("tree", Value::String("x".into())),
            ]),
            Broken::Undeclared => row.extend([
                ("at", Value::UnsignedInt(0)),
                ("tree", Value::String("x".into())),
                ("text", Value::String("again".into())),
            ]),
            Broken::Missing => row.push(("at", Value::UnsignedInt(0))),
        }
        Ok(vec![row])
    }
}

/// An analyzer that says each form of a document, a word, is unknown
/// where no `def/name` fact names it, at the form's place: it reads the
/// definitions through the environment, and counts the documents it
/// analyzed.
#[derive(Debug, Default)]
struct Defined {
    analyzed: AtomicUsize,
}

impl NotationAnalyze for Defined {
    fn analyze<'s>(&'s self, forms: &'s [Value], facts: &'s dyn Facts) -> Selected<'s> {
        Box::pin(async move {
            self.analyzed.fetch_add(1, Ordering::SeqCst);
            let defined = facts
                .select(
                    Selector::new().the(
                        "def/name"
                            .parse()
                            .map_err(|error| EvaluationError::Store(format!("{error}")))?,
                    ),
                )
                .await?;
            Ok(forms
                .iter()
                .enumerate()
                .filter(|(_, form)| !defined.iter().any(|fact| &fact.is == *form))
                .map(|(at, form)| {
                    vec![
                        ("at", Value::UnsignedInt(at as u128)),
                        ("severity", Value::String("error".into())),
                        ("code", Value::String("unknown".into())),
                        (
                            "message",
                            Value::String(format!("nothing defines {form:?}")),
                        ),
                        ("path", Value::String(String::new())),
                    ]
                })
                .collect())
        })
    }
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn concept(field: &str, relation: &str) -> ConceptDescriptor {
    serde_json::from_value(serde_json::json!({
        "with": { field: { "the": relation, "as": "text:", "cardinality": "many" } }
    }))
    .expect("a concept")
}

/// `note/text` of `?this` is `?text`.
fn texts() -> Premise {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: concept("text", "note/text"),
        terms,
    }))
}

/// `notation/read` of `?text`, its `cell` as `?out`.
fn read_premise(cell: &str) -> Result<Premise, TypeError> {
    let mut terms = Parameters::new();
    terms.insert("text".into(), Term::var("text"));
    terms.insert(cell.into(), Term::var("out"));
    Ok(Premise::Assert(Proposition::Formula(
        FormulaQuery::NotationRead(NotationReadQuery::new(terms)?),
    )))
}

/// A document of `forms`, each a word, as the list `notation/analyze`
/// takes.
fn document(forms: &[&str]) -> Value {
    Value::Composite(Composite::list(forms.iter().map(|form| text(form))).expect("a list"))
}

/// `notation/analyze` of the document of the one form `hi`, its
/// `message` as `?out`.
fn analyze_premise() -> Result<Premise, TypeError> {
    analyze_document(&["hi"])
}

/// `notation/analyze` of the document of `forms`, its `message` as
/// `?out` and its `at` as `?at`.
fn analyze_document(forms: &[&str]) -> Result<Premise, TypeError> {
    let mut terms = Parameters::new();
    terms.insert("forms".into(), Term::Constant(document(forms)));
    terms.insert("message".into(), Term::var("out"));
    terms.insert("at".into(), Term::var("at"));
    Ok(Premise::Assert(Proposition::Resolver(Box::new(
        ResolverQuery::NotationAnalyze(NotationAnalyzeQuery::new(terms)?),
    ))))
}

/// The rows of a premise query, as each entity and its `out`.
fn outs<'a>(rows: impl IntoIterator<Item = &'a PremiseRow>) -> Vec<(Entity, Value)> {
    let mut outs: Vec<(Entity, Value)> = rows
        .into_iter()
        .filter_map(|row| Some((row.entity()?.clone(), row.get("out")?.clone())))
        .collect();
    outs.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then(format!("{:?}", a.1).cmp(&format!("{:?}", b.1)))
    });
    outs
}

async fn write<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    attribute: Relation,
    of: &Entity,
    value: &str,
) -> Result<()> {
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(attribute.of(of.clone()).is(value.to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

async fn read_facts<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    name: &str,
    selector: Selector<Constrained>,
    session: &Peer<S, Session>,
) -> Result<Vec<Fact>> {
    let branch = repo.branch(name).load().perform(session).await?;
    Ok(branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(session)
        .await?
        .try_collect::<Vec<Fact>>()
        .await?)
}

/// A premise query asks `notation/read` through the reader the
/// environment holds: a row for each form it reads of each text.
#[dialog_common::test]
async fn it_asks_the_reader_the_environment_holds() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    supply_read(&session, Arc::new(Words));
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let a: Entity = "id:a".parse()?;
    write(&branch, &session, the!("note/text"), &a, "hello there").await?;
    let query = PremiseQuery::new(vec![texts(), read_premise("tree")?], ["out"])?.this("this")?;
    let rows = branch
        .query()
        .select(query)
        .perform(&session)
        .try_vec()
        .await?;
    assert_eq!(
        outs(&rows),
        vec![(a.clone(), text("hello")), (a, text("there"))]
    );
    Ok(())
}

/// A reader that takes each word of a text for a form, as [`Words`]
/// does, and counts the texts it is asked to read.
#[derive(Debug, Default)]
struct Counted {
    read: AtomicUsize,
}

impl NotationRead for Counted {
    fn read(&self, text: &str) -> Result<Vec<Output>, EvaluationError> {
        self.read.fetch_add(1, Ordering::SeqCst);
        if text.contains("unreadable") {
            return Err(EvaluationError::Store(format!("cannot read {text}")));
        }
        Words.read(text)
    }
}

/// The trees `notation/read` of the constant `text` answers on
/// `branch`, asked alone.
async fn read_constant<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    text: &str,
) -> Result<Vec<PremiseRow>, EvaluationError> {
    let mut terms = Parameters::new();
    terms.insert("text".into(), Term::Constant(self::text(text)));
    terms.insert("tree".into(), Term::var("tree"));
    let premise = Premise::Assert(Proposition::Formula(FormulaQuery::NotationRead(
        NotationReadQuery::new(terms).map_err(|error| EvaluationError::Store(error.to_string()))?,
    )));
    let query = PremiseQuery::new(vec![premise], ["tree"])
        .map_err(|error| EvaluationError::Store(error.to_string()))?;
    branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await
}

/// The trees a premise query asking `notation/read` of every note's
/// text answers on `branch`, each beside its note.
async fn trees<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<(Entity, Value)>> {
    let query = PremiseQuery::new(vec![texts(), read_premise("tree")?], ["out"])?.this("this")?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(outs(&rows))
}

/// What the reader gives for a text is kept by the text, in the formula
/// cache the environment holds: a second evaluation over the same texts,
/// and a second note holding a text already read, call the reader for no
/// text again; two different texts share no rows, each read once.
#[dialog_common::test]
async fn it_reads_each_text_once_and_keeps_its_rows_by_the_text() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let reader = Arc::new(Counted::default());
    supply_read(&session, reader.clone());
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let (a, b, c): (Entity, Entity, Entity) = ("id:a".parse()?, "id:b".parse()?, "id:c".parse()?);
    write(&branch, &session, the!("note/text"), &a, "hello there").await?;
    write(&branch, &session, the!("note/text"), &b, "other words").await?;
    let first = trees(&branch, &session).await?;
    assert_eq!(
        first,
        vec![
            (a.clone(), text("hello")),
            (a.clone(), text("there")),
            (b.clone(), text("other")),
            (b.clone(), text("words")),
        ],
        "two texts, each its own rows"
    );
    assert_eq!(reader.read.load(Ordering::SeqCst), 2, "each text read once");

    assert_eq!(trees(&branch, &session).await?, first);
    assert_eq!(
        reader.read.load(Ordering::SeqCst),
        2,
        "evaluated again, nothing read again"
    );

    write(&branch, &session, the!("note/text"), &c, "hello there").await?;
    let third = trees(&branch, &session).await?;
    assert!(third.contains(&(c.clone(), text("hello"))), "{third:?}");
    assert_eq!(
        reader.read.load(Ordering::SeqCst),
        2,
        "a text read before is not read again for another note"
    );
    Ok(())
}

/// Supplying another reader lets go of what the one before read: the
/// next evaluation reads every text through the new one.
#[dialog_common::test]
async fn it_reads_through_a_reader_supplied_after_another() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let before = Arc::new(Counted::default());
    supply_read(&session, before.clone());
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let a: Entity = "id:a".parse()?;
    write(&branch, &session, the!("note/text"), &a, "hello").await?;
    trees(&branch, &session).await?;
    let after = Arc::new(Counted::default());
    supply_read(&session, after.clone());
    trees(&branch, &session).await?;
    assert_eq!(
        (
            before.read.load(Ordering::SeqCst),
            after.read.load(Ordering::SeqCst)
        ),
        (1, 1)
    );
    Ok(())
}

/// A text the reader fails on is not kept: asked again, it is read
/// again, and fails again, naming what failed.
#[dialog_common::test]
async fn it_keeps_no_failure_of_the_reader() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let reader = Arc::new(Counted::default());
    supply_read(&session, reader.clone());
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    for _ in 0..2 {
        let failed = read_constant(&branch, &session, "an unreadable text").await;
        assert!(
            matches!(&failed, Err(EvaluationError::Store(why)) if why.contains("unreadable")),
            "{failed:?}"
        );
    }
    assert_eq!(reader.read.load(Ordering::SeqCst), 2, "read each time");
    Ok(())
}

/// The texts kept are bounded, [`READ_CACHE_CAPACITY`] of them: one more
/// lets go of the oldest no evaluation has asked for since, which is read
/// again when asked, while the newest is still kept. They are kept apart
/// from the formula cache, which holds none of them.
#[dialog_common::test]
async fn it_keeps_no_more_texts_than_its_bound() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let reader = Arc::new(Counted::default());
    supply_read(&session, reader.clone());
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    for n in 0..=READ_CACHE_CAPACITY {
        read_constant(&branch, &session, &format!("text {n}")).await?;
    }
    let read = READ_CACHE_CAPACITY + 1;
    assert_eq!(reader.read.load(Ordering::SeqCst), read);
    read_constant(&branch, &session, &format!("text {READ_CACHE_CAPACITY}")).await?;
    assert_eq!(
        reader.read.load(Ordering::SeqCst),
        read,
        "the newest is kept"
    );
    read_constant(&branch, &session, "text 0").await?;
    assert_eq!(
        reader.read.load(Ordering::SeqCst),
        read + 1,
        "the oldest was let go"
    );
    // Apart from the formula cache the environment holds for formulas
    // marked cached, so a text per keystroke lets go of none of theirs.
    assert!(
        dialog_query::formula::FormulaCache::of(&session).is_empty(),
        "no text is kept in the formula cache"
    );
    Ok(())
}

/// A premise asking a declared formula in an environment that holds no
/// implementation of it fails the query, naming the formula: never a
/// query that answers nothing, with a text to read or with none. So does
/// the resolver.
#[dialog_common::test]
async fn it_fails_a_query_asking_what_no_implementation_is_held_for() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let empty = repo.branch("empty").open().perform(&session).await?;
    for (premise, name) in [
        (read_premise("tree")?, "notation/read"),
        (analyze_premise()?, "notation/analyze"),
    ] {
        let query = PremiseQuery::new(vec![texts(), premise], ["out"])?.this("this")?;
        let answered = empty
            .query()
            .select(query)
            .perform(&session)
            .try_vec()
            .await;
        assert!(
            matches!(&answered, Err(EvaluationError::Unsupplied { formula }) if formula == name),
            "with no text: {answered:?}"
        );
    }
    let branch = repo.branch("main").open().perform(&session).await?;
    write(&branch, &session, the!("note/text"), &"id:a".parse()?, "hi").await?;
    for (premise, name) in [
        (read_premise("tree")?, "notation/read"),
        (analyze_premise()?, "notation/analyze"),
    ] {
        let query = PremiseQuery::new(vec![texts(), premise], ["out"])?.this("this")?;
        let answered = branch
            .query()
            .select(query)
            .perform(&session)
            .try_vec()
            .await;
        assert!(
            matches!(&answered, Err(EvaluationError::Unsupplied { formula }) if formula == name),
            "{answered:?}"
        );
    }
    Ok(())
}

/// A declared formula and resolver have names, so a rule written as data
/// can name either, and each reads back as what it names.
#[dialog_common::test]
fn it_reads_a_declared_formula_written_as_data() -> Result<()> {
    let written = serde_json::json!({
        "assert": "notation/read",
        "where": { "text": { "?": { "name": "text" } }, "tree": { "?": { "name": "out" } } }
    });
    let read: Proposition = serde_json::from_value(written)?;
    assert!(
        matches!(&read, Proposition::Formula(FormulaQuery::NotationRead(_))),
        "{read:?}"
    );
    let written = serde_json::json!({
        "assert": "notation/analyze",
        "where": { "forms": { "?": { "name": "forms" } }, "message": { "?": { "name": "out" } } }
    });
    let analyze: Proposition = serde_json::from_value(written)?;
    assert!(
        matches!(&analyze, Proposition::Resolver(resolver)
            if matches!(**resolver, ResolverQuery::NotationAnalyze(_))),
        "{analyze:?}"
    );
    Ok(())
}

/// A rule holding a declared formula or resolver is refused when it is
/// compiled, as a deductive rule built directly, as one compiled from
/// its descriptor written as data, and as an inductive rule, naming it:
/// its implementation is only where the crate that supplies it is, and
/// what it does would become part of what a stored rule means. The
/// branch holds no `dialog.rule/source` after.
async fn refuses_a_rule_holding_a_supplied_formula<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    supply_read(session, Arc::new(Words));
    supply_analyze(session, Arc::new(Defined::default()));
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    write(
        &branch,
        session,
        the!("note/text"),
        &"id:a".parse()?,
        "hello",
    )
    .await?;
    for (premise, name) in [
        (read_premise("tree")?, "notation/read"),
        (analyze_premise()?, "notation/analyze"),
    ] {
        let premises = || vec![texts(), premise.clone()];
        let refused = |result: &Result<(), TypeError>| matches!(result, Err(TypeError::SuppliedInRule { formula }) if formula == name);

        let deduced = DeductiveRule::new(concept("out", "note/read"), premises()).map(|_| ());
        assert!(refused(&deduced), "{name}: {deduced:?}");

        let mut descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "out": { "the": "note/read", "as": "text:", "cardinality": "many" } } },
            "when": []
        }))?;
        for premise in premises() {
            let Premise::Assert(proposition) = premise else {
                unreachable!("asserted premises");
            };
            let written: Proposition = serde_json::from_value(serde_json::to_value(&proposition)?)?;
            descriptor.when.push(written);
        }
        let compiled = descriptor.compile().map(|_| ());
        assert!(refused(&compiled), "{name}: {compiled:?}");

        let induced = InductiveRule::new(concept("out", "note/read"), premises()).map(|_| ());
        assert!(refused(&induced), "{name}: {induced:?}");
    }
    let sources = read_facts(&repo, "main", Selector::new().the(source_attr()), session).await?;
    assert!(sources.is_empty(), "nothing is installed: {sources:?}");
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_refuses_a_rule_holding_a_supplied_formula_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    refuses_a_rule_holding_a_supplied_formula(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_refuses_a_rule_holding_a_supplied_formula_on_a_volatile_branch`
/// pins the same refusal there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_rule_holding_a_supplied_formula_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;

    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    refuses_a_rule_holding_a_supplied_formula(&session, &peer).await
}

/// A premise query selecting a variable none of its premises binds is
/// refused as it is built, naming it, and so is one keyed by such a
/// variable as its entity.
#[dialog_common::test]
fn it_refuses_a_premise_query_selecting_what_nothing_binds() -> Result<()> {
    let refused = PremiseQuery::new(vec![texts()], ["nowhere"]);
    assert!(
        matches!(&refused, Err(TypeError::UnselectedVariable { variable }) if variable == "nowhere"),
        "{refused:?}"
    );
    let refused = PremiseQuery::new(vec![texts()], ["text"])?.this("nowhere");
    assert!(
        matches!(&refused, Err(TypeError::UnselectedVariable { variable }) if variable == "nowhere"),
        "{refused:?}"
    );
    Ok(())
}

/// A subscription over a premise query asking `notation/read` follows
/// the texts it reads: a commit that changes one retracts the rows of
/// the old text and asserts those of the new.
#[dialog_common::test]
async fn it_keeps_a_subscription_to_what_is_read_current() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    supply_read(&session, Arc::new(Words));
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let a: Entity = "id:a".parse()?;
    write(&branch, &session, the!("note/text"), &a, "hi").await?;
    let query = PremiseQuery::new(vec![texts(), read_premise("tree")?], ["out"])?.this("this")?;
    let mut subscription = branch.subscribe(query);
    let first = subscription.poll(&session).await?.expect("initial");
    assert_eq!(outs(&first.asserted), vec![(a.clone(), text("hi"))]);

    #[allow(deprecated)]
    branch
        .transaction()
        .retract(the!("note/text").of(a.clone()).is("hi".to_string()))
        .assert(the!("note/text").of(a.clone()).is("hello".to_string()))
        .commit()
        .publish()
        .perform(&session)
        .await?;
    let moved = subscription
        .poll(&session)
        .await?
        .expect("the subscription moved");
    assert_eq!(outs(&moved.asserted), vec![(a.clone(), text("hello"))]);
    assert_eq!(outs(&moved.retracted), vec![(a.clone(), text("hi"))]);
    let held: BTreeMap<Entity, Value> = outs(subscription.results()).into_iter().collect();
    assert_eq!(held, BTreeMap::from([(a, text("hello"))]));
    Ok(())
}

/// A resolver that reads facts through the environment records what it
/// read as demand, as a scan does: a subscription over it is left alone
/// by a commit of a fact it did not read, and evaluated again when one
/// it read, a definition, changes.
#[dialog_common::test]
async fn it_follows_the_definitions_a_resolver_reads() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let analyzer = Arc::new(Defined::default());
    supply_analyze(&session, analyzer.clone());
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let a: Entity = "id:a".parse()?;
    write(&branch, &session, the!("note/text"), &a, "hi").await?;
    let query = PremiseQuery::new(vec![texts(), analyze_premise()?], ["out"])?.this("this")?;
    let mut subscription = branch.subscribe(query);
    let first = subscription.poll(&session).await?.expect("initial");
    assert_eq!(first.asserted.len(), 1, "hi is unknown: {first:?}");
    let analyzed = analyzer.analyzed.load(Ordering::SeqCst);

    write(&branch, &session, the!("note/other"), &a, "unrelated").await?;
    let unmoved = subscription.poll(&session).await?;
    assert!(unmoved.is_none(), "a fact nothing read: {unmoved:?}");
    assert_eq!(
        analyzer.analyzed.load(Ordering::SeqCst),
        analyzed,
        "not analyzed again for a fact it did not read"
    );

    write(&branch, &session, the!("def/name"), &"id:d".parse()?, "hi").await?;
    let moved = subscription
        .poll(&session)
        .await?
        .expect("a definition it read changed");
    assert_eq!(moved.retracted.len(), 1, "hi is defined now: {moved:?}");
    assert!(subscription.results().is_empty());
    Ok(())
}

/// `notation/analyze` takes a document's forms at once, so what it says
/// of one form can depend on the others; each row says which form it is
/// about, by its place in the list, from zero, as `notation/read`'s `at`
/// does. Given two forms, the first defined, it answers one row, for the
/// second.
#[dialog_common::test]
async fn it_analyzes_a_document_and_says_which_form_each_row_is_about() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    supply_analyze(&session, Arc::new(Defined::default()));
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let a: Entity = "id:a".parse()?;
    write(&branch, &session, the!("note/text"), &a, "a note").await?;
    write(
        &branch,
        &session,
        the!("def/name"),
        &"id:d".parse()?,
        "known",
    )
    .await?;
    let query = PremiseQuery::new(
        vec![texts(), analyze_document(&["known", "unknown"])?],
        ["out", "at"],
    )?
    .this("this")?;
    let rows = branch
        .query()
        .select(query)
        .perform(&session)
        .try_vec()
        .await?;
    let said: Vec<(Option<&Value>, Option<&Value>)> = rows
        .iter()
        .map(|row| (row.get("at"), row.get("out")))
        .collect();
    assert_eq!(
        said,
        vec![(
            Some(&Value::UnsignedInt(1)),
            Some(&text("nothing defines String(\"unknown\")"))
        )],
        "{rows:?}"
    );
    Ok(())
}

/// `forms` is a list: a premise giving it another value is refused as it
/// is built, naming the cell.
#[dialog_common::test]
fn it_refuses_an_analysis_of_what_is_not_a_list_of_forms() {
    let mut terms = Parameters::new();
    terms.insert("forms".into(), Term::Constant(text("(concept)")));
    terms.insert("message".into(), Term::var("out"));
    let refused = NotationAnalyzeQuery::new(terms);
    assert!(
        matches!(&refused, Err(TypeError::KindMismatch { binding, .. }) if binding == "forms"),
        "{refused:?}"
    );
}

/// `notation/read` of the constant `text`, its `at` as `?at` and its
/// `tree` as `?tree`.
fn read_text(text: &str) -> Result<Premise, TypeError> {
    let mut terms = Parameters::new();
    terms.insert("text".into(), Term::Constant(self::text(text)));
    terms.insert("at".into(), Term::var("at"));
    terms.insert("tree".into(), Term::var("tree"));
    Ok(Premise::Assert(Proposition::Formula(
        FormulaQuery::NotationRead(NotationReadQuery::new(terms)?),
    )))
}

/// Each row's `at` and `out` or `tree`, in order of `at`.
fn placed(rows: &[PremiseRow], cell: &str) -> Vec<(Value, Value)> {
    let mut placed: Vec<(Value, Value)> = rows
        .iter()
        .filter_map(|row| Some((row.get("at")?.clone(), row.get(cell)?.clone())))
        .collect();
    placed.sort_by(|a, b| format!("{:?}", a.0).cmp(&format!("{:?}", b.0)));
    placed
}

/// A premise query needs no entity: `notation/read` asked of a constant
/// text, and no other premise, answers a row a form on a branch that
/// holds nothing, each row the values it selects and no entity.
#[dialog_common::test]
async fn it_reads_a_constant_text_with_nothing_stored() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    supply_read(&session, Arc::new(Words));
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let query = PremiseQuery::new(vec![read_text("hello world")?], ["at", "tree"])?;
    let rows = branch
        .query()
        .select(query)
        .perform(&session)
        .try_vec()
        .await?;
    assert!(rows.iter().all(|row| row.entity().is_none()), "{rows:?}");
    assert_eq!(
        placed(&rows, "tree"),
        vec![
            (Value::UnsignedInt(0), text("hello")),
            (Value::UnsignedInt(1), text("world")),
        ]
    );
    Ok(())
}

/// `notation/analyze` asked of a constant document, and no other
/// premise, answers its rows on a branch that holds nothing; a
/// subscription over it is evaluated again when a definition the
/// analyzer read changes, though nothing it answers has an entity.
#[dialog_common::test]
async fn it_analyzes_constant_forms_with_nothing_stored_and_follows_definitions() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    supply_analyze(&session, Arc::new(Defined::default()));
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let query = PremiseQuery::new(vec![analyze_document(&["x", "y"])?], ["at", "out"])?;
    let mut subscription = branch.subscribe(query);
    let first = subscription.poll(&session).await?.expect("initial");
    assert_eq!(
        placed(&first.asserted, "out"),
        vec![
            (Value::UnsignedInt(0), text("nothing defines String(\"x\")")),
            (Value::UnsignedInt(1), text("nothing defines String(\"y\")")),
        ]
    );
    write(&branch, &session, the!("def/name"), &"id:d".parse()?, "x").await?;
    let moved = subscription
        .poll(&session)
        .await?
        .expect("a definition it read changed");
    assert_eq!(
        placed(&moved.retracted, "out"),
        vec![(Value::UnsignedInt(0), text("nothing defines String(\"x\")"))]
    );
    assert!(moved.asserted.is_empty(), "{moved:?}");
    assert_eq!(
        placed(subscription.results(), "out"),
        vec![(Value::UnsignedInt(1), text("nothing defines String(\"y\")"))]
    );
    Ok(())
}

/// A selected variable a row binds to no value, an optional field the
/// entity has no claim of, is absent from that row's values, and the
/// row is answered: not an error.
#[dialog_common::test]
async fn it_leaves_a_selected_variable_a_row_does_not_bind_out_of_the_row() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let a: Entity = "id:a".parse()?;
    write(&branch, &session, the!("note/text"), &a, "hi").await?;
    let noted: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": {
            "text": { "the": "note/text", "as": "text:", "cardinality": "many" },
            "tag": { "the": "note/tag", "as": "text:", "cardinality": "many", "optional": true }
        }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    terms.insert("tag".into(), Term::var("tag"));
    let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: noted,
        terms,
    }));
    let query = PremiseQuery::new(vec![premise], ["text", "tag"])?.this("this")?;
    let rows = branch
        .query()
        .select(query)
        .perform(&session)
        .try_vec()
        .await?;
    let answered: Vec<_> = rows
        .iter()
        .map(|row| (row.entity(), row.values()))
        .collect();
    assert_eq!(
        answered,
        vec![(
            Some(&a),
            &BTreeMap::from([("text".to_string(), text("hi"))])
        )]
    );
    Ok(())
}

/// What a premise query asking `broken` over one text answers.
async fn broken_answer(broken: Broken) -> Result<Result<Vec<PremiseRow>, EvaluationError>> {
    let (session, peer) = test_session_with_peer().await;
    supply_read(&session, Arc::new(broken));
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    write(&branch, &session, the!("note/text"), &"id:a".parse()?, "hi").await?;
    let query = PremiseQuery::new(vec![texts(), read_premise("tree")?], ["out"])?.this("this")?;
    Ok(branch
        .query()
        .select(query)
        .perform(&session)
        .try_vec()
        .await)
}

/// A row that gives a cell a value of another type than the engine
/// declares for it fails the query, naming the formula and the cell.
#[dialog_common::test]
async fn it_fails_a_query_whose_reader_mistypes_an_output() -> Result<()> {
    let answered = broken_answer(Broken::Mistyped).await?;
    assert!(
        matches!(&answered, Err(EvaluationError::MistypedOutput { formula, cell, .. })
            if formula == "notation/read" && cell == "at"),
        "{answered:?}"
    );
    Ok(())
}

/// A row that gives a value for a cell the engine does not declare as an
/// output fails the query, naming the formula and the cell.
#[dialog_common::test]
async fn it_fails_a_query_whose_reader_writes_an_undeclared_cell() -> Result<()> {
    let answered = broken_answer(Broken::Undeclared).await?;
    assert!(
        matches!(&answered, Err(EvaluationError::UndeclaredOutput { formula, cell })
            if formula == "notation/read" && cell == "text"),
        "{answered:?}"
    );
    Ok(())
}

/// A row that leaves out an output the engine declares fails the query,
/// naming the formula and the cell.
#[dialog_common::test]
async fn it_fails_a_query_whose_reader_leaves_an_output_out() -> Result<()> {
    let answered = broken_answer(Broken::Missing).await?;
    assert!(
        matches!(&answered, Err(EvaluationError::MissingOutput { formula, cell })
            if formula == "notation/read" && cell == "tree"),
        "{answered:?}"
    );
    Ok(())
}
