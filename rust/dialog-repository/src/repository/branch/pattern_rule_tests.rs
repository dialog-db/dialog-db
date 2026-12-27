//! A rule that holds a pattern is stored, its body in format 5 of a rule
//! body, and runs from what is stored: committed through a transaction,
//! a batch, or a query layer's changes, read back from a branch loaded
//! afresh, held in the session overlay, and kept current by a
//! subscription. Run on the volatile and the filesystem providers.
//!
//! A rule that holds a constant map or list, inside a pattern or as a
//! term, is stored and runs from what is stored the same way.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    Changes, Composite, Entity, Fact, Relation as CorpusRelation, Selector, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::body::format_of;
use dialog_query::rule::write::Write;
use dialog_query::types::Any;
use dialog_query::{
    ConceptConclusion, ConceptDescriptor, DeductiveRule, InductiveRule, MapPattern, Parameters,
    Pattern, Premise, Proposition, SetPart, Term, the,
};
use futures_util::TryStreamExt as _;
use futures_util::stream;
use ipld_core::ipld::Ipld;
use std::slice::from_ref;

use crate::helpers::test_repo;
use crate::rules::source_attr;
use crate::{Branch, Repository};

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn concept(field: &str, relation: &str, value_type: &str) -> ConceptDescriptor {
    serde_json::from_value(serde_json::json!({
        "with": { field: { "the": relation, "as": value_type, "cardinality": "many" } }
    }))
    .expect("a concept")
}

/// `note/payload` of `?this` matches `{key ?heading ..}`.
fn payload_premise(key: Value) -> Result<Premise> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.set(
        "payload".into(),
        Pattern::Map(
            MapPattern::new([(key, Pattern::Term(Term::var("heading")))])?
                .with_rest(Term::<Any>::blank()),
        ),
    );
    Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: concept("payload", "note/payload", "composite:map"),
        terms,
    })))
}

/// `note/payload` of `?this` matches `{"title" ?heading ..}`.
fn titled_premise() -> Result<Premise> {
    payload_premise(text("title"))
}

/// A deductive rule concluding `note/heading` from a pattern.
fn deductive() -> Result<DeductiveRule> {
    Ok(DeductiveRule::new(
        concept("heading", "note/heading", "text:"),
        vec![titled_premise()?],
    )?)
}

/// An inductive rule writing `note/heading` from a pattern.
fn inductive() -> Result<InductiveRule> {
    Ok(InductiveRule::new(
        concept("heading", "note/heading", "text:"),
        vec![titled_premise()?],
    )?)
}

/// A deductive rule whose pattern holds a constant map: `note/payload`
/// of `?this` matches `{"title" ?heading, "by" {"name" "me"} ..}`.
fn by_me() -> Result<DeductiveRule> {
    let by: Value = Composite::map([(text("name"), text("me"))])?.into();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.set(
        "payload".into(),
        Pattern::Map(
            MapPattern::new([
                (text("title"), Pattern::Term(Term::var("heading"))),
                (text("by"), Pattern::Term(Term::Constant(by))),
            ])?
            .with_rest(Term::<Any>::blank()),
        ),
    );
    Ok(DeductiveRule::new(
        concept("heading", "note/heading", "text:"),
        vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: concept("payload", "note/payload", "composite:map"),
            terms,
        }))],
    )?)
}

/// The facts a branch, loaded afresh, holds under `selector`.
async fn read<S: PeerSpace>(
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

fn payload(title: &str) -> Result<Composite> {
    Ok(Composite::map([(text("title"), text(title))])?)
}

/// Commits the branch's first fact: `id:milk` titled "Buy milk".
async fn seed<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<()> {
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(
            the!("note/payload")
                .of("id:milk".parse::<Entity>()?)
                .is(payload("Buy milk")?),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// Commits `of`'s payload titled `title`.
async fn write<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &Entity,
    title: &str,
) -> Result<()> {
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(the!("note/payload").of(of.clone()).is(payload(title)?))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// `note/heading` of `?this` is `?heading`.
fn headings() -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("heading".into(), Term::var("heading"));
    ConceptQuery {
        predicate: concept("heading", "note/heading", "text:"),
        terms,
    }
}

/// The headings a batch of concept rows binds, by entity.
fn titles<'a>(rows: impl IntoIterator<Item = &'a ConceptConclusion>) -> Vec<(Entity, Value)> {
    let mut titles: Vec<(Entity, Value)> = rows
        .into_iter()
        .filter_map(|row| {
            Some((
                row.entity().clone(),
                row.source().value_of("heading")?.clone(),
            ))
        })
        .collect();
    titles.sort_by(|a, b| a.0.cmp(&b.0));
    titles
}

/// The headings `name`, loaded afresh, derives.
async fn derived<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    name: &str,
    session: &Peer<S, Session>,
) -> Result<Vec<(Entity, Value)>> {
    let branch = repo.branch(name).load().perform(session).await?;
    let rows = branch
        .query()
        .select(headings())
        .perform(session)
        .try_vec()
        .await?;
    Ok(titles(&rows))
}

/// What `name`, loaded afresh, holds of `rule`: its body, in format 5,
/// which reads back as the rule under the entity it is stored under.
async fn stored<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    name: &str,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<u8>> {
    let sources = read(
        repo,
        name,
        Selector::new().of(rule.clone()).the(source_attr()),
        session,
    )
    .await?;
    let [source] = sources.as_slice() else {
        anyhow::bail!("one body is stored for the rule, found {}", sources.len());
    };
    let Value::Bytes(bytes) = &source.is else {
        anyhow::bail!("the body is bytes");
    };
    assert_eq!(format_of(bytes), Some(6), "the body is a set of writes");
    Ok(bytes.clone())
}

/// Asserts `stage` into a transaction on `name` beside a plain fact and
/// commits: the commit lands both, and `name`, loaded afresh, holds the
/// rule's body and derives the heading through it.
async fn committed<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    name: &str,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
    stage: Changes,
) -> Result<()> {
    let branch = repo.branch(name).open().perform(session).await?;
    seed(&branch, session).await?;
    let before = branch.revision();
    let bystander: Entity = "id:bystander".parse()?;
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(
            the!("note/title")
                .of(bystander.clone())
                .is("kept".to_string()),
        )
        .integrate(stage)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_ne!(branch.revision(), before, "the head moved");
    assert_eq!(
        read(repo, name, Selector::new().of(bystander), session)
            .await?
            .len(),
        1,
        "the statement beside the rule was written"
    );
    let body = stored(repo, name, session, &rule.this()).await?;
    assert!(
        DeductiveRule::decode(&body)
            .map_err(anyhow::Error::msg)?
            .stored_as(&rule.this())
    );
    let milk: Entity = "id:milk".parse()?;
    assert_eq!(
        derived(repo, name, session).await?,
        vec![(milk, text("Buy milk"))],
        "the stored rule fires"
    );
    Ok(())
}

/// A deductive and an inductive rule that hold a pattern commit,
/// asserted on the transaction itself, staged in a batch, or carried in
/// a query layer's changes, and fire from what is stored. So does a rule
/// that holds a constant map inside its pattern.
async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let rule = deductive()?;
    let milk: Entity = "id:milk".parse()?;
    let call: Entity = "id:call".parse()?;

    // Asserted on the transaction.
    let branch = repo.branch("main").open().perform(session).await?;
    seed(&branch, session).await?;
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let body = stored(&repo, "main", session, &rule.this()).await?;
    assert_eq!(body, rule.encode(), "the body is the rule's encoding");
    assert!(
        DeductiveRule::decode(&body)
            .map_err(anyhow::Error::msg)?
            .stored_as(&rule.this())
    );
    assert_eq!(
        derived(&repo, "main", session).await?,
        vec![(milk.clone(), text("Buy milk"))]
    );
    // A payload written after the rule is read through it.
    write(&branch, session, &call, "Call mum").await?;
    assert_eq!(
        derived(&repo, "main", session).await?,
        vec![
            (call.clone(), text("Call mum")),
            (milk.clone(), text("Buy milk"))
        ]
    );
    // Retracting the rule by value finds its body by encoding it.
    #[allow(deprecated)]
    branch
        .transaction()
        .retract(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(
        read(&repo, "main", Selector::new().of(rule.this()), session)
            .await?
            .is_empty(),
        "retracting the rule erases every fact of it"
    );
    assert!(derived(&repo, "main", session).await?.is_empty());

    // Beside other statements, through the batch a statement stages.
    let mut staged = Changes::new();
    staged.assert(&rule);
    committed(&repo, "staged", session, &rule, staged).await?;

    // A query layer's changes carry the body as data laid over a read,
    // which nothing kept apart as the engine's: a copy of them committed
    // is an application's write of a rule's storage, refused, and
    // nothing is written (R39). A rule is installed as a statement.
    let layer = branch.with(&rule);
    let refused_on = repo.branch("layer").open().perform(session).await?;
    seed(&refused_on, session).await?;
    let before = refused_on.revision();
    #[allow(deprecated)]
    let refused = refused_on
        .transaction()
        .assert(layer.changes().clone())
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &refused,
            Err(crate::CommitError::Fact(
                dialog_corpus::DialogCorpusError::ReservedRelation(said)
            )) if said.starts_with("dialog.rule/")
        ),
        "{refused:?}"
    );
    assert_eq!(refused_on.revision(), before, "nothing is written");
    assert!(
        read(&repo, "layer", Selector::new().of(rule.this()), session)
            .await?
            .is_empty(),
        "no fact of the rule is written"
    );

    // An inductive rule fires at commit, from its stored body.
    let induced = inductive()?;
    let inducing = repo.branch("induced").open().perform(session).await?;
    #[allow(deprecated)]
    inducing
        .transaction()
        .assert(&induced)
        .commit()
        .publish()
        .perform(session)
        .await?;
    stored(&repo, "induced", session, &induced.this()).await?;
    write(&inducing, session, &call, "Call mum").await?;
    let written = read(
        &repo,
        "induced",
        Selector::new().the("note/heading".parse()?),
        session,
    )
    .await?;
    assert_eq!(
        written
            .iter()
            .map(|fact| (fact.of.clone(), fact.is.clone()))
            .collect::<Vec<_>>(),
        vec![(call.clone(), text("Call mum"))],
        "the inductive rule wrote the heading at commit"
    );

    // A rule that holds a constant map inside its pattern commits, and
    // fires from its stored body on the payload that holds the constant.
    let by_me = by_me()?;
    let holding = repo.branch("by-me").open().perform(session).await?;
    seed(&holding, session).await?;
    #[allow(deprecated)]
    holding
        .transaction()
        .assert(&by_me)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let body = stored(&repo, "by-me", session, &by_me.this()).await?;
    assert_eq!(body, by_me.encode(), "the body is the rule's encoding");
    assert!(
        DeductiveRule::decode(&body)
            .map_err(anyhow::Error::msg)?
            .stored_as(&by_me.this())
    );
    let by: Value = Composite::map([(text("name"), text("me"))])?.into();
    #[allow(deprecated)]
    holding
        .transaction()
        .assert(the!("note/payload").of(call.clone()).is(Composite::map([
            (text("title"), text("Call mum")),
            (text("by"), by),
        ])?))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        derived(&repo, "by-me", session).await?,
        vec![(call, text("Call mum"))],
        "the stored rule fires on the payload by me alone"
    );
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_commits_a_pattern_rule_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_commits_a_pattern_rule_on_a_volatile_branch` pins the same
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_commits_a_pattern_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;

    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}

/// The branch's session overlay holds a pattern rule as it holds any
/// rule, its body in format 5: asserted there, or applied from a query
/// layer's changes, it lands, and every query of the branch derives
/// through it. So does a rule that holds a constant map inside its
/// pattern.
#[dialog_common::test]
async fn it_holds_a_pattern_rule_in_the_session_overlay() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    seed(&branch, &session).await?;
    let rule = deductive()?;
    let milk: Entity = "id:milk".parse()?;

    let before = branch.overlay().revision();
    branch.overlay().assert(&rule)?;
    assert_ne!(branch.overlay().revision(), before, "the rule landed");
    let sources = branch
        .overlay()
        .scan(&Selector::new().of(rule.this()).the(source_attr()));
    let [source] = sources.as_slice() else {
        anyhow::bail!("one body, found {}", sources.len());
    };
    assert!(matches!(&source.is, Value::Bytes(bytes) if format_of(bytes) == Some(6)));
    let rows = branch
        .query()
        .select(headings())
        .perform(&session)
        .try_vec()
        .await?;
    assert_eq!(titles(&rows), vec![(milk.clone(), text("Buy milk"))]);

    // Gone with its facts when it is retracted.
    branch.overlay().retract(&rule)?;
    assert!(
        branch
            .overlay()
            .scan(&Selector::new().of(rule.this()))
            .is_empty()
    );
    let rows = branch
        .query()
        .select(headings())
        .perform(&session)
        .try_vec()
        .await?;
    assert!(rows.is_empty());

    // A query layer's changes apply.
    let layer = branch.with(&rule);
    branch.overlay().apply(layer.changes().clone())?;
    let rows = branch
        .query()
        .select(headings())
        .perform(&session)
        .try_vec()
        .await?;
    assert_eq!(titles(&rows), vec![(milk, text("Buy milk"))]);

    // A rule that holds a constant map inside its pattern lands, its body
    // in format 5, which reads back as the rule.
    let by_me = by_me()?;
    branch.overlay().assert(&by_me)?;
    let sources = branch
        .overlay()
        .scan(&Selector::new().of(by_me.this()).the(source_attr()));
    let [source] = sources.as_slice() else {
        anyhow::bail!("one body, found {}", sources.len());
    };
    let Value::Bytes(body) = &source.is else {
        anyhow::bail!("the body is bytes");
    };
    assert_eq!(format_of(body), Some(6));
    assert!(
        DeductiveRule::decode(body)
            .map_err(anyhow::Error::msg)?
            .stored_as(&by_me.this())
    );
    Ok(())
}

/// Polls the subscription to `headings` and checks what it asserts and
/// retracts.
macro_rules! polled {
    ($subscription:expr, $session:expr, asserted: $asserted:expr, retracted: $retracted:expr $(,)?) => {{
        let delta = $subscription
            .poll($session)
            .await?
            .expect("the subscription moved");
        assert_eq!(titles(&delta.asserted), $asserted, "asserted");
        assert_eq!(titles(&delta.retracted), $retracted, "retracted");
    }};
}

/// A subscription to the concept a stored pattern rule concludes is kept
/// current: a commit that adds a payload the pattern matches asserts its
/// heading, one that changes the title retracts the old heading and
/// asserts the new, and one that leaves no title retracts it. The rule
/// is committed, so the subscription reads it from the branch; and it is
/// in the session overlay, from which the subscription reads it the
/// same way.
#[dialog_common::test]
async fn it_keeps_a_subscription_through_a_stored_pattern_rule_current() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let rule = deductive()?;
    for overlay in [false, true] {
        let branch = repo
            .branch(if overlay { "overlay" } else { "committed" })
            .open()
            .perform(&session)
            .await?;
        seed(&branch, &session).await?;
        if overlay {
            branch.overlay().assert(&rule)?;
        } else {
            #[allow(deprecated)]
            branch
                .transaction()
                .assert(&rule)
                .commit()
                .publish()
                .perform(&session)
                .await?;
        }
        let milk: Entity = "id:milk".parse()?;
        let call: Entity = "id:call".parse()?;

        let mut subscription = branch.subscribe(headings());
        let first = subscription.poll(&session).await?.expect("initial");
        assert_eq!(
            titles(&first.asserted),
            vec![(milk.clone(), text("Buy milk"))]
        );

        write(&branch, &session, &call, "Call mum").await?;
        polled!(subscription, &session,
            asserted: vec![(call.clone(), text("Call mum"))],
            retracted: vec![]);

        // A payload with an entry the pattern does not name still
        // matches: the blank rest takes it.
        let with_done = Composite::map([
            (text("title"), text("Call dad")),
            (text("done"), Value::Boolean(true)),
        ])?;
        #[allow(deprecated)]
        branch
            .transaction()
            .retract(
                the!("note/payload")
                    .of(call.clone())
                    .is(payload("Call mum")?),
            )
            .assert(the!("note/payload").of(call.clone()).is(with_done.clone()))
            .commit()
            .publish()
            .perform(&session)
            .await?;
        polled!(subscription, &session,
            asserted: vec![(call.clone(), text("Call dad"))],
            retracted: vec![(call.clone(), text("Call mum"))]);

        // A payload with no title is a value the pattern does not match.
        #[allow(deprecated)]
        branch
            .transaction()
            .retract(the!("note/payload").of(call.clone()).is(with_done))
            .assert(
                the!("note/payload")
                    .of(call.clone())
                    .is(Composite::map([(text("note"), text("later"))])?),
            )
            .commit()
            .publish()
            .perform(&session)
            .await?;
        polled!(subscription, &session,
            asserted: vec![],
            retracted: vec![(call, text("Call dad"))]);
    }
    Ok(())
}

/// A standing fold over the concept a stored pattern rule concludes
/// counts, per titled entity, the headings the rule derives for it, and
/// a commit that adds a payload reports the count that started to hold
/// and the one that stopped.
#[dialog_common::test]
async fn it_keeps_a_fold_through_a_stored_pattern_rule_current() -> Result<()> {
    use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
    use dialog_query::{AttributeQuery, Conclusion as _, Fold};

    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let milk: Entity = "id:milk".parse()?;
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(the!("note/title").of(milk.clone()).is("Milk".to_string()))
        .assert(&deductive()?)
        .commit()
        .publish()
        .perform(&session)
        .await?;

    let mut inputs = headings();
    inputs.terms.insert("this".into(), Term::var("t"));
    let fold = Fold::new(
        AttributeQuery::new(
            Term::from(the!("note/title")),
            Term::<Entity>::var("t"),
            Term::<Any>::var("name"),
            Term::var("cause"),
            None,
        ),
        inputs,
        Reduce::new(
            vec!["t".into()],
            vec![ReduceEntry::new(
                "titled",
                Aggregator::Count,
                Term::var("heading"),
            )],
        ),
    );
    let count = |rows: &[dialog_query::FoldConclusion]| -> Vec<(Entity, Value)> {
        rows.iter()
            .filter_map(|row| Some((row.this().clone(), row.get("titled")?.clone())))
            .collect()
    };

    let mut subscription = branch.subscribe_fold(fold);
    let first = subscription.poll(&session).await?.expect("initial");
    assert_eq!(
        count(&first.asserted),
        vec![(milk.clone(), Value::UnsignedInt(0))]
    );

    write(&branch, &session, &milk, "Buy milk").await?;
    let delta = subscription.poll(&session).await?.expect("a heading added");
    assert_eq!(
        count(&delta.asserted),
        vec![(milk.clone(), Value::UnsignedInt(1))]
    );
    assert_eq!(count(&delta.retracted), vec![(milk, Value::UnsignedInt(0))]);
    Ok(())
}

/// `table/row` of `?this` is `?row`, the row as one record.
fn rows() -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("row".into(), Term::var("row"));
    ConceptQuery {
        predicate: concept("row", "table/row", "composite:map"),
        terms,
    }
}

/// `row(this, row) :- title(this, title), rank(this, rank),
/// row == {title: title, rank: rank}`: a rule whose conclusion builds a
/// record from several of its variables with a map pattern, the whole
/// row as one record under one attribute. It is what a query of more
/// than one column compiles to.
///
/// With `symbols` the row is a record proper, keyed by the attributes
/// `table/title` and `table/rank`; without, by the text `title` and
/// `rank`.
fn row_rule(symbols: bool) -> Result<DeductiveRule> {
    let read = |relation: &str, declared: &str, variable: &str| {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("is".into(), Term::var(variable));
        Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: concept("is", relation, declared),
            terms,
        }))
    };
    let row = Pattern::Map(MapPattern::new([
        (column("title", symbols)?, Pattern::Term(Term::var("title"))),
        (column("rank", symbols)?, Pattern::Term(Term::var("rank"))),
    ])?);
    Ok(DeductiveRule::new(
        concept("row", "table/row", "composite:map"),
        vec![
            read("note/title", "text:", "title"),
            read("note/rank", "natural:", "rank"),
            row.is(Term::<Any>::var("row")),
        ],
    )?)
}

/// The rows a batch binds, by entity, each as the record it is.
fn records<'a>(rows: impl IntoIterator<Item = &'a ConceptConclusion>) -> Vec<(Entity, Value)> {
    let mut records: Vec<(Entity, Value)> = rows
        .into_iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("row")?.clone())))
        .collect();
    records.sort_by(|a, b| a.0.cmp(&b.0));
    records
}

/// A row's key for the column `name`: the attribute `table/<name>`
/// with `symbols`, else the text `name`.
fn column(name: &str, symbols: bool) -> Result<Value> {
    Ok(if symbols {
        Value::Symbol(format!("table/{name}").parse::<CorpusRelation>()?)
    } else {
        text(name)
    })
}

fn record(symbols: bool, title: &str, rank: u128) -> Result<Value> {
    Ok(Composite::map([
        (column("title", symbols)?, text(title)),
        (column("rank", symbols)?, Value::UnsignedInt(rank)),
    ])?
    .into())
}

/// The case the notation needs: a deductive rule whose conclusion builds
/// a record from several of its variables with a map pattern, keyed by
/// text and, as a record proper, by attributes, committed to a branch
/// and asserted into a session's ephemeral overlay, then subscribed to. Rows arrive when their columns are written, change
/// when a column does, and leave when one is retracted. On a branch
/// loaded afresh the committed rule's body is format 5 and derives the
/// same rows.
#[dialog_common::test]
async fn it_keeps_rows_a_stored_rule_builds_as_records_current() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let milk: Entity = "id:milk".parse()?;
    let call: Entity = "id:call".parse()?;

    for (symbols, overlay) in [(false, false), (false, true), (true, false), (true, true)] {
        let rule = row_rule(symbols)?;
        let name = format!(
            "{}-{}",
            if symbols { "symbols" } else { "text" },
            if overlay { "overlay" } else { "committed" }
        );
        let name = name.as_str();
        let branch = repo.branch(name).open().perform(&session).await?;
        #[allow(deprecated)]
        branch
            .transaction()
            .assert(
                the!("note/title")
                    .of(milk.clone())
                    .is("Buy milk".to_string()),
            )
            .assert(the!("note/rank").of(milk.clone()).is(1u64))
            .commit()
            .publish()
            .perform(&session)
            .await?;
        if overlay {
            branch.overlay().assert(&rule)?;
        } else {
            #[allow(deprecated)]
            branch
                .transaction()
                .assert(&rule)
                .commit()
                .publish()
                .perform(&session)
                .await?;
            stored(&repo, name, &session, &rule.this()).await?;
            let loaded = repo.branch(name).load().perform(&session).await?;
            let rows = loaded
                .query()
                .select(rows())
                .perform(&session)
                .try_vec()
                .await?;
            assert_eq!(
                records(&rows),
                vec![(milk.clone(), record(symbols, "Buy milk", 1)?)]
            );
        }

        let mut subscription = branch.subscribe(rows());
        let first = subscription.poll(&session).await?.expect("initial");
        assert_eq!(
            records(&first.asserted),
            vec![(milk.clone(), record(symbols, "Buy milk", 1)?)]
        );

        // A row arrives once both its columns are written.
        #[allow(deprecated)]
        branch
            .transaction()
            .assert(
                the!("note/title")
                    .of(call.clone())
                    .is("Call mum".to_string()),
            )
            .assert(the!("note/rank").of(call.clone()).is(2u64))
            .commit()
            .publish()
            .perform(&session)
            .await?;
        let arrived = subscription.poll(&session).await?.expect("a row arrived");
        assert_eq!(
            records(&arrived.asserted),
            vec![(call.clone(), record(symbols, "Call mum", 2)?)]
        );
        assert!(arrived.retracted.is_empty());

        // A column changes: the old row leaves and the new one arrives.
        #[allow(deprecated)]
        branch
            .transaction()
            .retract(the!("note/rank").of(call.clone()).is(2u64))
            .assert(the!("note/rank").of(call.clone()).is(3u64))
            .commit()
            .publish()
            .perform(&session)
            .await?;
        let changed = subscription.poll(&session).await?.expect("a row changed");
        assert_eq!(
            records(&changed.asserted),
            vec![(call.clone(), record(symbols, "Call mum", 3)?)]
        );
        assert_eq!(
            records(&changed.retracted),
            vec![(call.clone(), record(symbols, "Call mum", 2)?)]
        );

        // A column is retracted: the row leaves.
        #[allow(deprecated)]
        branch
            .transaction()
            .retract(
                the!("note/title")
                    .of(milk.clone())
                    .is("Buy milk".to_string()),
            )
            .commit()
            .publish()
            .perform(&session)
            .await?;
        let left = subscription.poll(&session).await?.expect("a row left");
        assert!(left.asserted.is_empty());
        assert_eq!(
            records(&left.retracted),
            vec![(milk.clone(), record(symbols, "Buy milk", 1)?)]
        );
    }
    Ok(())
}

/// `bytes`, a stored body, stamped with `format` instead.
fn restamped(bytes: &[u8], format: u64) -> Result<Vec<u8>> {
    let mut body: Ipld = serde_ipld_dagcbor::from_slice(bytes)?;
    let Ipld::Map(envelope) = &mut body else {
        anyhow::bail!("a body is a map");
    };
    envelope.insert("format".into(), Ipld::Integer(i128::from(format)));
    Ok(serde_ipld_dagcbor::to_vec(&body)?)
}

/// Commits every fact asserting `rule` stages, its body replaced by `body`.
async fn install_as<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
    body: Vec<u8>,
) -> Result<()> {
    let mut staged = Changes::new();
    staged.assert(rule);
    let instructions: Vec<_> = staged
        .into_instructions()
        .into_iter()
        .map(|instruction| match instruction {
            dialog_corpus::Instruction::Assert(mut fact, cardinality)
                if fact.the == source_attr() =>
            {
                fact.is = Value::Bytes(body.clone());
                dialog_corpus::Instruction::Assert(fact, cardinality)
            }
            other => other,
        })
        .collect();
    branch
        .commit(stream::iter(instructions))
        // Landed as a replica wrote it: no application writes a rule's
        // storage (R39).
        .machinery()
        .perform(session)
        .await?;
    Ok(())
}

/// The rule bodies `branch` does not read, as `dialog.rule/invalid`
/// answers: each rule's entity and why.
async fn invalid<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("reason".into(), Term::var("reason"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "reason": { "the": "dialog.rule/invalid", "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            Some((
                row.entity().clone(),
                row.source().value_of("reason")?.clone(),
            ))
        })
        .collect())
}

/// `Branch::upgrade_rules` rewrites a body in an earlier format, stored
/// under the rule's identity, into the format this release writes, a set
/// of writes, and leaves a body in that format as it is. A format 3 body
/// of a rule of terms is rewritten, the bytes the rule encodes to now,
/// and the pattern rule's and the plain rule's bodies are not touched; a
/// second run rewrites nothing.
#[dialog_common::test]
async fn it_rewrites_only_bodies_below_format_4_on_upgrade() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    seed(&branch, &session).await?;
    let pattern = deductive()?;
    let plain = DeductiveRule::new(
        concept("label", "note/label", "text:"),
        vec![{
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("is".into(), Term::var("label"));
            Premise::Assert(Proposition::Concept(ConceptQuery {
                predicate: concept("is", "note/title", "text:"),
                terms,
            }))
        }],
    )?;
    let earlier = DeductiveRule::new(
        concept("tag", "note/tag", "text:"),
        vec![{
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("is".into(), Term::var("tag"));
            Premise::Assert(Proposition::Concept(ConceptQuery {
                predicate: concept("is", "note/title", "text:"),
                terms,
            }))
        }],
    )?;
    assert_eq!(format_of(&plain.encode()), Some(6));
    assert_eq!(format_of(&pattern.encode()), Some(6));
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(&pattern)
        .assert(&plain)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    install_as(
        &branch,
        &session,
        &earlier,
        stamped(Some(3), &earlier.descriptor())?,
    )
    .await?;
    assert_eq!(
        format_of(&stored_bytes(&repo, &session, &earlier.this()).await?),
        Some(3)
    );

    let upgraded = branch.upgrade_rules().perform(&session).await?;
    assert_eq!(upgraded.rewritten, vec![earlier.this()]);
    assert!(upgraded.reinstalled.is_empty());
    assert!(upgraded.undecodable.is_empty());
    assert_eq!(
        stored_bytes(&repo, &session, &earlier.this()).await?,
        earlier.encode(),
        "rewritten as a set of writes"
    );
    assert_eq!(
        stored_bytes(&repo, &session, &plain.this()).await?,
        plain.encode()
    );
    assert_eq!(
        stored_bytes(&repo, &session, &pattern.this()).await?,
        pattern.encode()
    );
    branch.refresh(&session).await?;
    let again = branch.upgrade_rules().perform(&session).await?;
    assert!(again.rewritten.is_empty(), "{:?}", again.rewritten);
    assert_eq!(
        derived(&repo, "main", &session).await?,
        vec![("id:milk".parse()?, text("Buy milk"))],
        "the pattern rule still fires"
    );
    Ok(())
}

/// The one body `main` holds for `rule`, in whatever format.
async fn stored_bytes<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<u8>> {
    let sources = read(
        repo,
        "main",
        Selector::new().of(rule.clone()).the(source_attr()),
        session,
    )
    .await?;
    let [source] = sources.as_slice() else {
        anyhow::bail!("one body is stored for the rule, found {}", sources.len());
    };
    let Value::Bytes(bytes) = &source.is else {
        anyhow::bail!("the body is bytes");
    };
    Ok(bytes.clone())
}

/// A release meets a body in a format later than it reads, as one that
/// reads up to format 4 meets the format 5 body of a pattern rule: it
/// does not read it, so the rule is inert, derives nothing, and is listed
/// in `dialog.rule/invalid` as newer, and no read fails over it. Pinned
/// here with the pattern rule's body stamped format 7, the format after
/// this release's, on the same path.
#[dialog_common::test]
async fn it_leaves_a_body_in_a_later_format_inert() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    seed(&branch, &session).await?;
    let rule = deductive()?;
    install_as(&branch, &session, &rule, restamped(&rule.encode(), 7)?).await?;
    assert!(
        derived(&repo, "main", &session).await?.is_empty(),
        "the rule derives nothing"
    );
    assert_eq!(
        invalid(&branch, &session).await?,
        vec![(
            rule.this(),
            text("newer: the body is in format 7, and this release reads up to 6")
        )]
    );
    Ok(())
}

/// A deductive rule concluding `note/others` from a set pattern:
/// `note/tags` of `?this` is a set of `"pinned"` and the members
/// `?others` holds, one set.
fn tagged() -> Result<DeductiveRule> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.set(
        "tags".into(),
        Pattern::set([
            SetPart::one(Pattern::Term(Term::Constant(text("pinned")))),
            SetPart::run(Pattern::Term(Term::var("others"))),
        ])?,
    );
    Ok(DeductiveRule::new(
        concept("others", "note/others", "composite:list"),
        vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: concept("tags", "note/tags", "composite:list"),
            terms,
        }))],
    )?)
}

/// `bytes`, a stored body, with the runs of the one set pattern in it
/// made what `forge` makes of the one variable they are.
fn with_runs(bytes: &[u8], forge: impl Fn(Ipld) -> Vec<Ipld>) -> Result<Vec<u8>> {
    fn walk(node: &mut Ipld, forge: &dyn Fn(Ipld) -> Vec<Ipld>, found: &mut usize) {
        match node {
            Ipld::Map(map) if map.contains_key("runs") => {
                if let Some(Ipld::List(runs)) = map.get_mut("runs")
                    && let [run] = runs.as_slice()
                {
                    *runs = forge(run.clone());
                    *found += 1;
                }
            }
            Ipld::Map(map) => map.values_mut().for_each(|value| walk(value, forge, found)),
            Ipld::List(items) => items.iter_mut().for_each(|item| walk(item, forge, found)),
            _ => {}
        }
    }
    let mut body: Ipld = serde_ipld_dagcbor::from_slice(bytes)?;
    let mut found = 0;
    walk(&mut body, &forge, &mut found);
    anyhow::ensure!(found == 1, "one set pattern in the body, found {found}");
    Ok(serde_ipld_dagcbor::to_vec(&body)?)
}

/// The map of one entry, `{key value}`.
fn keyed(key: &str, value: Ipld) -> Ipld {
    Ipld::Map([(key.to_string(), value)].into())
}

/// [`tagged`]'s body with a second run beside its own, a variable alone
/// as that is: two parts that hold the same members, neither the more
/// specific, which no author can write.
fn unparted(bytes: &[u8]) -> Result<Vec<u8>> {
    with_runs(bytes, |run| {
        let other = keyed("?", keyed("name", Ipld::String("other".into())));
        vec![run, other]
    })
}

/// [`tagged`]'s body with its run made `... ["assert" ?others]`, so that
/// the variable it concludes holds what was taken of each member, which
/// no author may conclude outside a run.
fn collected(bytes: &[u8]) -> Result<Vec<u8>> {
    with_runs(bytes, |run| {
        let kind = keyed("text:", Ipld::String("assert".into()));
        vec![keyed("tuple", Ipld::List(vec![kind, run]))]
    })
}

/// `note/reached` of `?this` is the set of what the runs `...{ "email":
/// ?e, .. }` and `...{ "phone": ?n, .. }` took of the members of
/// `note/contacts`: each record takes other entries, so a member with
/// both keys is in both runs.
fn reached() -> Result<DeductiveRule> {
    let run = |key: &str, taken: &str| -> Result<SetPart> {
        Ok(SetPart::run(Pattern::Map(
            MapPattern::new([(text(key), Pattern::Term(Term::var(taken)))])?
                .with_rest(Term::<Any>::blank()),
        )))
    };
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.set(
        "contacts".into(),
        Pattern::set([run("email", "e")?, run("phone", "n")?])?,
    );
    Ok(DeductiveRule::deduce(
        vec![Write::new(
            serde_json::from_value(serde_json::json!({
                "the": "note/reached", "as": "composite:list", "cardinality": "many"
            }))?,
            Term::<Any>::var("this"),
            Pattern::set_of(["e", "n"].map(|taken| SetPart::run(Pattern::Term(Term::var(taken))))),
        )],
        vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: concept("contacts", "note/contacts", "composite:list"),
            terms,
        }))],
    )?)
}

/// [`reached`], committed, runs from what is stored: a subscription
/// reports what both runs took of a member with both keys, again where
/// the set changes, and nothing where a member fits neither run, and a
/// branch loaded afresh derives the same.
async fn shared_member_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = &test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let milk: Entity = "id:milk".parse()?;
    let contact = |entries: &[(&str, &str)]| -> Result<Value> {
        Ok(Composite::map(entries.iter().map(|(key, value)| (text(key), text(value))))?.into())
    };
    let both = contact(&[("email", "e2"), ("phone", "p2")])?;
    let first = Composite::set([contact(&[("email", "e1")])?, both.clone()])?;
    let second = Composite::set([both.clone()])?;
    let stray = Composite::set([both, contact(&[("fax", "f")])?])?;
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(the!("note/contacts").of(milk.clone()).is(first.clone()))
        .assert(&reached()?)
        .commit()
        .publish()
        .perform(session)
        .await?;

    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("reached".into(), Term::var("reached"));
    let asked = ConceptQuery {
        predicate: concept("reached", "note/reached", "composite:list"),
        terms,
    };
    let sets = |rows: &[ConceptConclusion]| -> Vec<Value> {
        rows.iter()
            .filter_map(|row| row.source().value_of("reached").cloned())
            .collect()
    };
    let of = |members: &[&str]| -> Result<Value> {
        Ok(Composite::set(members.iter().map(|member| text(member)))?.into())
    };
    let mut subscription = branch.subscribe(asked.clone());
    let delta = subscription.poll(session).await?.expect("initial");
    let all = of(&["e1", "e2", "p2"])?;
    assert_eq!(sets(&delta.asserted), from_ref(&all));

    let mut held = first;
    let mut derived = vec![all];
    for (next, expected) in [(second, vec![of(&["e2", "p2"])?]), (stray, vec![])] {
        #[allow(deprecated)]
        branch
            .transaction()
            .retract(the!("note/contacts").of(milk.clone()).is(held))
            .assert(the!("note/contacts").of(milk.clone()).is(next.clone()))
            .commit()
            .publish()
            .perform(session)
            .await?;
        let delta = subscription.poll(session).await?.expect("a change");
        assert_eq!(sets(&delta.asserted), expected);
        assert_eq!(sets(&delta.retracted), derived);
        let loaded = repo.branch("main").load().perform(session).await?;
        let rows: Vec<ConceptConclusion> = loaded
            .query()
            .select(asked.clone())
            .perform(session)
            .try_vec()
            .await?;
        assert_eq!(sets(&rows), expected, "loaded afresh");
        (held, derived) = (next, expected);
    }
    assert!(invalid(&branch, session).await?.is_empty());
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_runs_a_stored_rule_that_puts_a_member_in_two_runs_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    shared_member_scenario(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_runs_a_stored_rule_that_puts_a_member_in_two_runs_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_runs_a_stored_rule_that_puts_a_member_in_two_runs_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;

    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    shared_member_scenario(&session, &peer).await
}

/// Why the body [`unparted`] forges is refused.
const UNPARTED: &str = "neither is the more specific";

/// Why the body [`collected`] forges is refused.
const COLLECTED: &str = "is taken of each member of a set by a run of a set pattern";

/// A peer can store a rule no author could write: [`tagged`] with its
/// body forged by `forge`, refused with what `says`. The rule is set
/// aside: it derives nothing and is listed in `dialog.rule/invalid` with why, while the branch opens,
/// another rule derives as it did, and a commit after it lands and is
/// derived from. The body is written the way a peer's arrives, as a
/// replica wrote it, never through the check an author's rule passes.
async fn forged_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    forge: fn(&[u8]) -> Result<Vec<u8>>,
    says: &str,
) -> Result<()> {
    let repo = &test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    seed(&branch, session).await?;
    let milk: Entity = "id:milk".parse()?;
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(
            the!("note/tags")
                .of(milk.clone())
                .is(Composite::set([text("pinned"), text("Dairy")])?),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    let plain = deductive()?;
    install_as(&branch, session, &plain, plain.encode()).await?;
    let before = vec![(milk.clone(), text("Buy milk"))];
    assert_eq!(derived(repo, "main", session).await?, before);

    let rule = tagged()?;
    install_as(&branch, session, &rule, forge(&rule.encode())?).await?;
    assert_eq!(
        derived(repo, "main", session).await?,
        before,
        "the other rule derives as it did, and the rule set aside derives nothing"
    );
    let set_aside = invalid(&branch, session).await?;
    assert!(
        matches!(
            set_aside.as_slice(),
            [(entity, Value::String(why))]
                if *entity == rule.this() && why.contains(says)
        ),
        "{set_aside:?}"
    );

    // The branch still takes a commit, and derives from it.
    let bread: Entity = "id:bread".parse()?;
    write(&branch, session, &bread, "Buy bread").await?;
    let mut after = vec![(bread, text("Buy bread")), (milk, text("Buy milk"))];
    after.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(derived(repo, "main", session).await?, after);
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_sets_aside_a_peers_rule_whose_set_pattern_has_two_parts_alike_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    forged_scenario(&session, &peer, unparted, UNPARTED).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_sets_aside_a_peers_rule_whose_set_pattern_has_two_parts_alike_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_peers_rule_whose_set_pattern_has_two_parts_alike_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;

    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    forged_scenario(&session, &peer, unparted, UNPARTED).await
}

/// A variable a set's part collected, concluded outside a run: on the
/// volatile provider.
#[dialog_common::test]
async fn it_sets_aside_a_peers_rule_that_concludes_what_a_part_collected_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    forged_scenario(&session, &peer, collected, COLLECTED).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_sets_aside_a_peers_rule_that_concludes_what_a_part_collected_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_peers_rule_that_concludes_what_a_part_collected_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;

    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    forged_scenario(&session, &peer, collected, COLLECTED).await
}

/// `note/payload` of `?this` is `constant`, a map or a list with no
/// variable in it, and `note/title` of `?this` is `?heading`.
fn holding(constant: &Composite) -> Result<Vec<Premise>> {
    let mut payload = Parameters::new();
    payload.insert("this".into(), Term::var("this"));
    payload.set(
        "payload".into(),
        Pattern::Term(Term::Constant(constant.clone().into())),
    );
    let mut title = Parameters::new();
    title.insert("this".into(), Term::var("this"));
    title.insert("heading".into(), Term::var("heading"));
    Ok(vec![
        Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: concept("payload", "note/payload", "composite:map"),
            terms: payload,
        })),
        Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: concept("heading", "note/title", "text:"),
            terms: title,
        })),
    ])
}

/// A list nested in a map: `{"by" ["me" {"at" "home"}] "n" 2}`.
fn nested() -> Result<Composite> {
    let at: Value = Composite::map([(text("at"), text("home"))])?.into();
    let by: Value = Composite::tuple([text("me"), at])?.into();
    Ok(Composite::map([
        (text("by"), by),
        (text("n"), Value::UnsignedInt(2)),
    ])?)
}

/// Commits `of`'s payload `payload` and its title `title`.
async fn titled<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &Entity,
    payload: &Composite,
    title: &str,
) -> Result<()> {
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(the!("note/payload").of(of.clone()).is(payload.clone()))
        .assert(the!("note/title").of(of.clone()).is(title.to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// A rule that holds a composite constant is committed, read back from a
/// branch loaded afresh, and fires from its stored body: a deductive rule
/// derives the heading of the note whose payload is the constant and of
/// no other, and an inductive rule writes it at commit. Neither is listed
/// in `dialog.rule/invalid`.
async fn composite_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let constant = nested()?;
    let milk: Entity = "id:milk".parse()?;
    let call: Entity = "id:call".parse()?;

    let rule = DeductiveRule::new(
        concept("heading", "note/heading", "text:"),
        holding(&constant)?,
    )?;
    let branch = repo.branch("main").open().perform(session).await?;
    titled(&branch, session, &milk, &constant, "Buy milk").await?;
    titled(&branch, session, &call, &payload("Call mum")?, "Call mum").await?;
    #[allow(deprecated)]
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let body = stored_bytes(&repo, session, &rule.this()).await?;
    assert_eq!(body, rule.encode(), "the body is the rule's encoding");
    assert_eq!(format_of(&body), Some(6), "a set of writes");
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        invalid(&branch, session).await?,
        Vec::new(),
        "no body is invalid"
    );
    assert_eq!(
        derived(&repo, "main", session).await?,
        vec![(milk.clone(), text("Buy milk"))],
        "the stored rule fires"
    );

    let induced = InductiveRule::new(
        concept("heading", "note/heading", "text:"),
        holding(&constant)?,
    )?;
    let inducing = repo.branch("induced").open().perform(session).await?;
    #[allow(deprecated)]
    inducing
        .transaction()
        .assert(&induced)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let inducing = repo.branch("induced").load().perform(session).await?;
    assert_eq!(
        invalid(&inducing, session).await?,
        Vec::new(),
        "no body is invalid"
    );
    titled(&inducing, session, &call, &payload("Call mum")?, "Call mum").await?;
    titled(&inducing, session, &milk, &constant, "Buy milk").await?;
    let written = read(
        &repo,
        "induced",
        Selector::new().the("note/heading".parse()?),
        session,
    )
    .await?;
    assert_eq!(
        written
            .iter()
            .map(|fact| (fact.of.clone(), fact.is.clone()))
            .collect::<Vec<_>>(),
        vec![(milk, text("Buy milk"))],
        "the inductive rule wrote the heading at commit"
    );
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_fires_a_stored_rule_that_holds_a_composite_constant_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    composite_scenario(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_fires_a_stored_rule_that_holds_a_composite_constant_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_stored_rule_that_holds_a_composite_constant_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;

    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    composite_scenario(&session, &peer).await
}

/// `rule`, a canonical descriptor, stamped with `format` as a release
/// that wrote that format enveloped it, or bare when `format` is `None`.
fn stamped<T: serde::Serialize>(format: Option<u64>, rule: &T) -> Result<Vec<u8>> {
    #[derive(serde::Serialize)]
    struct Envelope<'a, T> {
        format: u64,
        rule: &'a T,
    }
    Ok(match format {
        Some(format) => serde_ipld_dagcbor::to_vec(&Envelope { format, rule })?,
        None => serde_ipld_dagcbor::to_vec(rule)?,
    })
}

/// A body that holds a pattern under a format below 5 is no body a
/// release wrote, deductive or inductive, and is judged no rule. Under
/// format 4 each reader refuses it as undecodable, and the judgement
/// names the deductive reading's refusal: for the deductive body, that
/// format 4 writes no pattern; for the inductive body, its missing
/// `deduce`. A format 4 body holds only keys this release knows, so the
/// inductive reading refuses the deductive body's `deduce` rather than
/// reading past it to a missing head. Under an older format, or bare, it is judged older, for
/// `upgrade_rules` to read. The same rule under format 5 is judged the
/// rule it is. Pinned as it stands so that reading each body's format
/// once changes none of it.
#[dialog_common::test]
fn a_pattern_under_an_earlier_format_is_judged_by_that_format() -> Result<()> {
    use crate::rules::error::{Hydrated, RuleError, judge};
    let deductive = deductive()?;
    let inductive = inductive()?;

    let four = stamped(Some(4), &deductive.descriptor())?;
    let judged = judge(&deductive.this(), &four);
    assert!(
        matches!(&judged, Err(RuleError::Undecodable { reason }) if reason.contains("in format 4, which writes no pattern")),
        "{judged:?}"
    );
    let four = stamped(
        Some(4),
        &inductive.concept_descriptor().expect("one concept"),
    )?;
    let judged = judge(&inductive.this(), &four);
    assert!(
        matches!(&judged, Err(RuleError::Undecodable { reason }) if reason.contains("missing field `deduce`")),
        "{judged:?}"
    );

    for this in [deductive.this(), inductive.this()] {
        let descriptor = |format| -> Result<Vec<u8>> {
            if this == deductive.this() {
                stamped(format, &deductive.descriptor())
            } else {
                stamped(
                    format,
                    &inductive.concept_descriptor().expect("one concept"),
                )
            }
        };
        let judged = judge(&this, &descriptor(Some(3))?);
        assert!(
            matches!(judged, Err(RuleError::Older { format: 3, .. })),
            "{judged:?}"
        );
        let judged = judge(&this, &descriptor(None)?);
        assert!(
            matches!(judged, Err(RuleError::Older { format: 0, .. })),
            "{judged:?}"
        );
        assert!(
            matches!(
                judge(&this, &descriptor(Some(5))?),
                Ok(Hydrated::Deductive(_) | Hydrated::Inductive(_))
            ),
            "format 5 holds a pattern"
        );
    }
    Ok(())
}
