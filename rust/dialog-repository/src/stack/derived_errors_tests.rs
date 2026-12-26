//! Every error a fact a rule derives can raise between its derivation and
//! the commit landing, each met as a peer's data meets it: the rule
//! arrives already written (`arrive`, the path a pull lands what another
//! replica wrote, which refuses no rule), and a local commit fires it
//! (`design/notation-integration.md` §2 L0, "What a rule's firing can
//! meet").
//!
//! What a rule derives never fails the commit that fires it: what the
//! rule or the data it read raises sets aside the match it stopped, or
//! the firing where its evaluation in full stopped, and `session:` says
//! why under `dialog.rule/set-aside`. The commit lands with what it
//! staged, the rule's other matches and the other rules' firings land,
//! and an unrelated read answers as before. A rule this replica writes is
//! refused where it is written when the rule alone shows every firing
//! would be refused (a reserved head attribute into the primary or a
//! durable layer), with the error a commit writing the fact itself meets.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use base58::ToBase58 as _;
use dialog_corpus::{
    Cardinality, Changes, Composite, DialogCorpusError, Entity, MAX_DEPTH, Selector,
    Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
use dialog_query::{
    AttributeQuery, DeductiveRule, InductiveRule, Proposition, Relation, Term, the,
};
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, fail_recursion, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::rules::error::set_aside_attr;
use crate::rules::source_attr;
use crate::{
    Branch, CommitError, Ephemeral, LayerDeclaration, LayerType, Stack, TreeReference,
    session_layer,
};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn entity(name: &str) -> Entity {
    name.parse().expect("an entity")
}

/// `cmd.ping/target` of `cmd`, `target`.
fn ping(cmd: &str, target: &str) -> impl dialog_corpus::Statement + use<> {
    the!("cmd.ping/target").of(entity(cmd)).is(entity(target))
}

/// A rule writing, for each `cmd.ping/target` of a command, `the` of the
/// command as the target, into `layer` when one is named, by the head's
/// `polarity` (`assert!` or `retract!`).
fn copying(polarity: &str, the: &str, layer: Option<Json>) -> Result<InductiveRule> {
    let mut written = json!({ "the": the, "as": "Entity" });
    if let Some(layer) = layer {
        written["in"] = layer;
    }
    Ok(serde_json::from_value(json!({
        polarity: { "with": { "seen": written } },
        "when": [{
            "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
            "where": { "this": var("this"), "target": var("seen") }
        }]
    }))?)
}

/// The well-behaved rule every scenario plants beside the bad one: it
/// copies each ping into `log/seen` in the primary.
fn seen_rule() -> Result<InductiveRule> {
    copying("assert!", "log/seen", None)
}

/// A fresh branch holding a note on `doc:other` no rule reads, with
/// `planted` arrived on it as a peer's data.
async fn planted<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    planted: Changes,
) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(
            entity("memory:notes"),
            LayerType::Branch,
        ))
        .assert(
            the!("doc/note")
                .of(entity("doc:other"))
                .is("unrelated".to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut planted = planted;
    seen_rule()?.assert(&mut planted);
    arrive(&branch, session, planted).await?;
    branch.refresh(session).await?;
    Ok(branch)
}

/// What `branch`'s tree holds of `the`, as `of value`, sorted.
async fn stored<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>> {
    branch.refresh(session).await?;
    let selector = Selector::new().the(the.parse()?);
    let stream = branch.claims().select(selector).perform(session).await?;
    let facts: Vec<_> = stream.collect().await;
    let mut rows = facts
        .into_iter()
        .map(|item| {
            let fact = item.and_then(|view| view.to_owned())?;
            Ok(format!("{} {:?}", fact.of, fact.is))
        })
        .collect::<Result<Vec<_>>>()?;
    rows.sort();
    Ok(rows)
}

/// What `memory` holds of `the`, as `of value`, sorted.
fn held(memory: &Ephemeral, the: &str) -> Vec<String> {
    let mut rows: Vec<String> = memory
        .scan(&Selector::new().the(the.parse().expect("a relation")))
        .into_iter()
        .map(|fact| format!("{} {:?}", fact.of, fact.is))
        .collect();
    rows.sort();
    rows
}

/// The reasons `memory`, a session store, gives under
/// `dialog.rule/set-aside` of `rule`.
fn reasons(memory: &Ephemeral, rule: &Entity) -> Vec<String> {
    memory
        .scan(&Selector::new().the(set_aside_attr()).of(rule.clone()))
        .into_iter()
        .filter_map(|fact| match fact.is {
            Value::String(reason) => Some(reason),
            _ => None,
        })
        .collect()
}

/// The session store of `stack`'s own layer.
fn own(stack: &Stack) -> Ephemeral {
    stack
        .layer(&session_layer())
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("a stack's own layer")
}

/// What `seen_rule` writes once `cmd` pinged `target`.
fn seen(cmd: &str, target: &str) -> String {
    format!("{cmd} Entity({:?})", entity(target))
}

/// A peer's rule writing a reserved attribute, `dialog.asset/size`, into
/// the primary, where a commit is refused one, never fails the local
/// commit that fires it: the commit lands with its ping, the well-behaved
/// rule beside it derives, the reserved fact is in no tree, the branch's
/// `session:` says why under `dialog.rule/set-aside`, and the unrelated
/// read answers as before. The same rule into a durable layer, through a
/// stack, is set aside alike, and so is the same rule into `session:`:
/// no layer takes a reserved attribute from a rule (R39).
async fn reserved_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let primary = copying("assert!", "dialog.asset/size", None)?;
    let durable = copying("assert!", "dialog.asset/size", Some(json!("memory:notes")))?;
    let own_layer = copying("assert!", "dialog.asset/size", Some(json!("session:")))?;
    let mut rules = Changes::new();
    primary.clone().assert(&mut rules);
    durable.clone().assert(&mut rules);
    own_layer.clone().assert(&mut rules);
    let branch = planted(session, peer, rules).await?;
    let unrelated = stored(&branch, session, "doc/note").await?;

    branch
        .transaction()
        .assert(ping("cmd:1", "doc:a"))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        stored(&branch, session, "cmd.ping/target").await?,
        vec![seen("cmd:1", "doc:a")]
    );
    assert_eq!(
        stored(&branch, session, "log/seen").await?,
        vec![seen("cmd:1", "doc:a")]
    );
    assert_eq!(
        stored(&branch, session, "dialog.asset/size").await?,
        Vec::<String>::new()
    );
    let said = reasons(branch.overlay(), &primary.this());
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("dialog.asset/size") && said[0].contains("Reserved"),
        "{said:?}"
    );
    // On a branch alone the durable layer is not held: its head is set
    // aside for that.
    assert_eq!(reasons(branch.overlay(), &durable.this()).len(), 1);
    assert_eq!(
        held(branch.overlay(), "dialog.asset/size"),
        Vec::<String>::new(),
        "into session: the reserved attribute is set aside"
    );
    let said = reasons(branch.overlay(), &own_layer.this());
    assert!(
        matches!(said.as_slice(), [reason] if reason.contains("dialog.asset/size")),
        "{said:?}"
    );
    assert_eq!(stored(&branch, session, "doc/note").await?, unrelated);

    // Through a stack holding `memory:notes`, the head into it is set
    // aside for the reserved attribute.
    let stack = branch.stack().perform(session).await?;
    stack
        .assert(ping("cmd:2", "doc:b"))
        .perform(session)
        .await?;
    assert_eq!(
        stored(&branch, session, "log/seen").await?,
        vec![seen("cmd:1", "doc:a"), seen("cmd:2", "doc:b")]
    );
    let said = reasons(&own(&stack), &durable.this());
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("dialog.asset/size") && said[0].contains("memory:notes"),
        "{said:?}"
    );
    let notes = stack
        .layer(&entity("memory:notes"))
        .expect("the durable layer");
    assert!(notes.durable().is_some(), "memory:notes is built");
    assert_eq!(
        stored(&branch, session, "dialog.asset/size").await?,
        Vec::<String>::new()
    );
    assert_eq!(stored(&branch, session, "doc/note").await?, unrelated);
    Ok(())
}

/// A rule this replica writes whose head writes a reserved attribute into
/// the primary or a constant durable layer, asserting or retracting, is
/// refused at the commit that writes it, with the error a commit writing
/// the fact itself meets, `ReservedRelation`, and nothing of the commit is
/// written. So is a head into a constant session layer, and one writing
/// under `dialog.rule/` or `dialog.concept/` (R39). A head into a channel
/// is installed, the channel taking what it writes as a dispatch, and one
/// into a layer the body binds is installed, and judged as it fires.
async fn refuses_reserved_install_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    for rule in [
        copying("assert!", "dialog.asset/size", None)?,
        copying("retract!", "dialog.asset/size", None)?,
        copying("assert!", "dialog.meta/x", Some(json!("memory:")))?,
        copying("assert!", "dialog.asset/size", Some(json!("memory:notes")))?,
        copying("assert!", "dialog.rule/note", None)?,
        copying("assert!", "dialog.asset/size", Some(json!("session:")))?,
        copying("assert!", "dialog.concept/note", None)?,
    ] {
        let installed = rule.this();
        let committed = branch
            .transaction()
            .assert(rule)
            .assert(ping("cmd:1", "doc:a"))
            .commit()
            .publish()
            .perform(session)
            .await;
        assert!(
            matches!(
                &committed,
                Err(CommitError::Fact(DialogCorpusError::ReservedRelation(said)))
                    if said.contains(&installed.to_string())
            ),
            "{committed:?}"
        );
        assert_eq!(
            stored(&branch, session, "cmd.ping/target").await?,
            Vec::<String>::new()
        );
        let bodies = stored(&branch, session, &source_attr().to_string()).await?;
        assert!(bodies.is_empty(), "{bodies:?}");
    }
    for rule in [
        copying("assert!", "dialog.asset/size", Some(json!("channel:")))?,
        copying("assert!", "dialog.asset/size", Some(var("seen")))?,
    ] {
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
    }
    Ok(())
}

/// The pointer facts of `memory:notes`, naming the revision `revision`
/// in the tree `tree`, as a primary holds them.
fn pointer(revision: Value, tree: &TreeReference) -> Changes {
    let mut changes = Changes::new();
    changes.associate(
        branch_revision_attr(),
        entity("memory:notes"),
        revision,
        Cardinality::One,
    );
    changes.associate(
        branch_tree_attr(),
        entity("memory:notes"),
        tree_value(tree),
        Cardinality::One,
    );
    changes
}

/// `doc/note` of `doc` as `text`, into `memory:notes`.
fn note_in_layer(doc: &str, text: &str) -> impl dialog_corpus::Statement + use<> {
    the!("doc/note")
        .of(entity(doc))
        .is(text.to_string())
        .at(entity("memory:notes"))
}

/// What `stack` reads of `doc/note`, through `memory:notes` when `layer`,
/// as `of value`, sorted.
async fn notes_read<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    layer: bool,
) -> Result<Vec<String>> {
    let mut query = AttributeQuery::from(
        Term::<Relation>::from(Relation::from(
            "doc/note".parse::<dialog_corpus::Relation>()?,
        ))
        .of(Term::<Entity>::var("e"))
        .is(Term::<String>::var("v")),
    );
    if layer {
        query = query.with_layer(Term::Constant(Value::Entity(entity("memory:notes"))));
    }
    rows_of(stack, session, query).await
}

/// What `stack` reads of `doc/note` through the layer `layer`, as
/// `of value`, sorted.
async fn read_in<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    layer: &str,
) -> Result<Vec<String>> {
    let query = AttributeQuery::from(
        Term::<Relation>::from(Relation::from(
            "doc/note".parse::<dialog_corpus::Relation>()?,
        ))
        .of(Term::<Entity>::var("e"))
        .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(entity(layer))));
    rows_of(stack, session, query).await
}

/// The rows `query` reads through `stack`, as `of value`, sorted.
async fn rows_of<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    query: AttributeQuery,
) -> Result<Vec<String>> {
    let claims: Vec<dialog_query::Claim> = stack
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let mut rows: Vec<String> = claims
        .iter()
        .map(|claim| format!("{} {:?}", claim.of, claim.is))
        .collect();
    rows.sort();
    Ok(rows)
}

/// A durable layer's pointer, `dialog.branch/revision` and
/// `dialog.branch/tree`, is the stack's to write: neither an application
/// nor a rule may move it. A commit staging one, through a stack or on a
/// branch alone, is refused with `ReservedRelation`, and nothing is
/// written; a rule this replica writes whose head writes one into the
/// primary is refused at the commit writing it, nothing written.
async fn refuses_pointer_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = planted(session, peer, Changes::new()).await?;
    let stack = branch.stack().perform(session).await?;
    stack
        .assert(note_in_layer("doc:1", "one"))
        .perform(session)
        .await?;
    let moved = stack
        .pointed(&entity("memory:notes"))
        .expect("the layer moved");
    branch.refresh(session).await?;
    let head = branch.revision();
    let before = stored(&branch, session, "dialog.branch/tree").await?;

    let through_stack = stack
        .transaction()
        .assert(pointer(revision_entity(&moved), &moved.tree))
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &through_stack,
            Err(CommitError::Fact(DialogCorpusError::ReservedRelation(said)))
                if said.contains("dialog.branch/")
        ),
        "{through_stack:?}"
    );
    let alone = branch
        .transaction()
        .assert(pointer(revision_entity(&moved), &moved.tree))
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &alone,
            Err(CommitError::Fact(DialogCorpusError::ReservedRelation(said)))
                if said.contains("dialog.branch/")
        ),
        "{alone:?}"
    );
    assert_eq!(branch.revision(), head, "nothing written");
    assert_eq!(
        stored(&branch, session, "dialog.branch/tree").await?,
        before
    );

    for the in ["dialog.branch/revision", "dialog.branch/tree"] {
        let rule = copying("assert!", the, None)?;
        let installed = rule.this();
        let committed = branch
            .transaction()
            .assert(rule)
            .assert(ping("cmd:1", "doc:a"))
            .commit()
            .publish()
            .perform(session)
            .await;
        assert!(
            matches!(
                &committed,
                Err(CommitError::Fact(DialogCorpusError::ReservedRelation(said)))
                    if said.contains(&installed.to_string()) && said.contains(the)
            ),
            "{committed:?}"
        );
        assert_eq!(branch.revision(), head, "nothing written");
    }
    Ok(())
}

/// A peer's rule deriving a durable layer's pointer, of the layer's own
/// entity, never moves the layer: on a branch alone and through a stack
/// each match is set aside and reported, the commit firing it lands, the
/// pointer stays where the stack put it, and a stack opened afterwards
/// reads the layer as before.
async fn peer_pointer_rule_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let revision = copying("assert!", "dialog.branch/revision", None)?;
    let tree = copying("assert!", "dialog.branch/tree", None)?;
    let mut rules = Changes::new();
    revision.clone().assert(&mut rules);
    tree.clone().assert(&mut rules);
    let branch = planted(session, peer, rules).await?;
    let stack = branch.stack().perform(session).await?;
    stack
        .assert(note_in_layer("doc:1", "one"))
        .perform(session)
        .await?;
    let pointers = stored(&branch, session, "dialog.branch/tree").await?;

    // The pinged entity is the layer's own, so each rule's head names
    // the layer's pointer.
    branch
        .transaction()
        .assert(ping("memory:notes", "doc:a"))
        .commit()
        .publish()
        .perform(session)
        .await?;
    for rule in [&revision, &tree] {
        let said = reasons(branch.overlay(), &rule.this());
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("Reserved"), "{said:?}");
    }
    stack
        .assert(ping("memory:notes", "doc:b"))
        .perform(session)
        .await?;
    for rule in [&revision, &tree] {
        let said = reasons(&own(&stack), &rule.this());
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("Reserved"), "{said:?}");
    }
    assert_eq!(
        stored(&branch, session, "log/seen").await?,
        vec![seen("memory:notes", "doc:b")],
        "the well-behaved rule beside them derives"
    );
    assert_eq!(
        stored(&branch, session, "dialog.branch/tree").await?,
        pointers
    );
    let reopened = branch.stack().perform(session).await?;
    assert_eq!(
        notes_read(&reopened, session, true).await?,
        vec![format!(
            "{} {:?}",
            entity("doc:1"),
            Value::String("one".into())
        )]
    );
    Ok(())
}

/// A pointer a peer syncs as plain data that names a revision this
/// replica cannot read (a tree it does not hold) never stops a stack
/// from opening: the claim, the layer's newest and only one, is reported
/// by `Stack::set_aside`, and the layer stands at it. A read that takes
/// the layer fails with `EvaluationError::UnreadLayer`, naming the
/// layer, the tree and the block, a read with `in` unbound among them,
/// and a write into the layer is refused with `CommitError::LayerUnread`,
/// writing nothing: the layer is never read as empty or written beside
/// the claim. A read of the primary alone answers as before, a write
/// into the primary lands, and another durable layer reads and takes a
/// write.
///
/// Before, the layer read as empty and a write into it landed beside
/// the claim (the maintainer's ruling of 2026-12-16: the newest claim
/// stands, with no fallback to an older one).
async fn unreadable_pointer_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = planted(session, peer, Changes::new()).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(
            entity("memory:other"),
            LayerType::Branch,
        ))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let nowhere = TreeReference::from([7u8; 32]);
    arrive(
        &branch,
        session,
        pointer(Value::Entity(entity("revision:nowhere")), &nowhere),
    )
    .await?;
    branch.refresh(session).await?;

    let stack = branch.stack().perform(session).await?;
    let reported = |stack: &Stack| {
        stack.set_aside().iter().any(|aside| {
            aside.layer == entity("memory:notes")
                && aside.reason.contains("cannot read")
                && aside.reason.contains("newest claim")
        })
    };
    assert!(reported(&stack), "{:?}", stack.set_aside());
    let unrelated = vec![format!(
        "{} {:?}",
        entity("doc:other"),
        Value::String("unrelated".into())
    )];
    assert_eq!(
        read_in(&stack, session, dialog_corpus::MEMORY).await?,
        unrelated,
        "the primary answers as before"
    );
    let block = nowhere.hash().to_base58();
    let unread = |read: &Result<Vec<String>>| match read {
        Ok(_) => false,
        Err(error) => matches!(
            error.downcast_ref::<dialog_query::EvaluationError>(),
            Some(dialog_query::EvaluationError::UnreadLayer { layer, tree, reason })
                if *layer == entity("memory:notes")
                    && *tree == nowhere.to_string()
                    && reason.contains(&block)
        ),
    };
    let read = notes_read(&stack, session, true).await;
    assert!(unread(&read), "a read of the layer: {read:?}");
    let read = notes_read(&stack, session, false).await;
    assert!(unread(&read), "a read with `in` unbound: {read:?}");

    // A write into the layer is refused, and writes nothing: the claim
    // is the only one in the primary, and still reported.
    let pointers = stored(&branch, session, "dialog.branch/tree").await?;
    let head = branch.revision();
    let written = stack
        .assert(note_in_layer("doc:1", "one"))
        .perform(session)
        .await;
    assert!(
        matches!(
            &written,
            Err(CommitError::LayerUnread { layer, tree, reason })
                if *layer == entity("memory:notes") && *tree == nowhere && reason.contains(&block)
        ),
        "{written:?}"
    );
    branch.refresh(session).await?;
    assert_eq!(branch.revision(), head, "the refused write wrote nothing");
    assert_eq!(
        stored(&branch, session, "dialog.branch/tree").await?,
        pointers
    );
    assert!(reported(&stack), "{:?}", stack.set_aside());

    // A write into the primary lands.
    stack
        .assert(the!("doc/note").of(entity("doc:2")).is("two".to_string()))
        .perform(session)
        .await?;
    assert_eq!(
        read_in(&stack, session, dialog_corpus::MEMORY).await?.len(),
        2,
        "the note of the primary, and the one written now"
    );

    // Another durable layer answers, and takes a write, beside it.
    assert!(
        !stack
            .set_aside()
            .iter()
            .any(|aside| aside.layer == entity("memory:other")),
        "only the unreadable layer is reported"
    );
    stack
        .assert(
            the!("doc/note")
                .of(entity("doc:3"))
                .is("three".to_string())
                .at(entity("memory:other")),
        )
        .perform(session)
        .await?;
    assert_eq!(
        read_in(&stack, session, "memory:other").await?,
        vec![format!(
            "{} {:?}",
            entity("doc:3"),
            Value::String("three".into())
        )]
    );
    let read = notes_read(&stack, session, true).await;
    assert!(unread(&read), "{read:?}");
    Ok(())
}

/// A rule writing `log/note` into the layer each command's `cmd.mark/at`
/// names, read untyped, for the command's `cmd.mark/doc`.
fn noting() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "note": { "the": "log/note", "as": "Entity", "in": var("at") } } },
        "when": [{
            "assert": { "with": {
                "doc": { "the": "cmd.mark/doc", "as": "Entity" },
                "at": { "the": "cmd.mark/at" }
            } },
            "where": { "this": var("note"), "doc": var("this"), "at": var("at") }
        }]
    }))?)
}

/// `cmd.mark/doc` and `cmd.mark/at` of `cmd`.
fn mark(cmd: &str, doc: &str, at: Value) -> Changes {
    let mut changes = Changes::new();
    changes.associate(
        "cmd.mark/doc".parse().expect("a relation"),
        entity(cmd),
        Value::Entity(entity(doc)),
        Cardinality::Many,
    );
    changes.associate(
        "cmd.mark/at".parse().expect("a relation"),
        entity(cmd),
        at,
        Cardinality::Many,
    );
    changes
}

/// A rule's matches are set aside one by one: one commit fires the
/// peer's `noting` for three commands, one naming its layer by text, one
/// by a layer the branch does not hold, and one by `session:`. The last
/// lands in `session:`; the other two are reported, each with its own
/// reason, and nothing they would have written lands; the well-behaved
/// rule fired by a ping in the same commit derives.
async fn per_match_layer_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = noting()?;
    let mut rules = Changes::new();
    rule.clone().assert(&mut rules);
    let branch = planted(session, peer, rules).await?;
    let unrelated = stored(&branch, session, "doc/note").await?;
    let mut marks = mark("cmd:1", "doc:1", Value::String("session:".into()));
    marks.merge(mark("cmd:2", "doc:2", Value::Entity(entity("memory:nope"))));
    marks.merge(mark("cmd:3", "doc:3", Value::Entity(session_layer())));
    branch
        .transaction()
        .assert(marks)
        .assert(ping("cmd:4", "doc:4"))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        held(branch.overlay(), "log/note"),
        vec![seen("doc:3", "cmd:3")],
        "the good match lands"
    );
    assert_eq!(
        stored(&branch, session, "log/note").await?,
        Vec::<String>::new()
    );
    let mut said = reasons(branch.overlay(), &rule.this());
    said.sort();
    assert_eq!(said.len(), 2, "{said:?}");
    assert!(
        said.iter()
            .any(|reason| reason.contains("String(\"session:\")")),
        "{said:?}"
    );
    assert!(
        said.iter().any(|reason| reason.contains("memory:nope")),
        "{said:?}"
    );
    assert_eq!(
        stored(&branch, session, "log/seen").await?,
        vec![seen("cmd:4", "doc:4")]
    );
    assert_eq!(stored(&branch, session, "doc/note").await?, unrelated);
    Ok(())
}

/// A rule filing each item under the key its `todo.item/index` holds,
/// read untyped, in the keyed collection `todo.indexed` of its list.
fn filing() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "entry": {
            "the": { "domain": "todo.indexed", "keyed": "dictionary" },
            "cardinality": "many",
            "as": "entity:"
        } } },
        "when": [{
            "assert": { "with": {
                "list": { "the": "todo.item/list", "as": "entity:" },
                "index": { "the": "todo.item/index" }
            } },
            "where": { "this": var("entry"), "list": var("this"), "index": var("entry/key") }
        }]
    }))?)
}

/// One item keyed by text and one by a number in one commit: the first
/// is filed, the second's match is set aside and reported.
async fn per_match_key_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = filing()?;
    let mut rules = Changes::new();
    rule.clone().assert(&mut rules);
    let branch = planted(session, peer, rules).await?;
    let unrelated = stored(&branch, session, "doc/note").await?;
    let mut items = Changes::new();
    for (item, index) in [
        ("item:1", Value::String("first".into())),
        ("item:2", Value::UnsignedInt(7)),
    ] {
        items.associate(
            "todo.item/list".parse()?,
            entity(item),
            Value::Entity(entity("list:1")),
            Cardinality::Many,
        );
        items.associate(
            "todo.item/index".parse()?,
            entity(item),
            index,
            Cardinality::Many,
        );
    }
    branch
        .transaction()
        .assert(items)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        stored(&branch, session, "todo.indexed/first").await?,
        vec![format!("list:1 Entity({:?})", entity("item:1"))],
        "the item keyed by text is filed"
    );
    let said = reasons(branch.overlay(), &rule.this());
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("todo.indexed") && said[0].contains('7'),
        "{said:?}"
    );
    assert_eq!(stored(&branch, session, "doc/note").await?, unrelated);
    Ok(())
}

/// `probe/joined` of an entity for its `probe/left` and `probe/right`,
/// each premise reading in a layer of its own, `?left` and `?right`. A
/// read of the deduction `:in` a layer evaluates within it only the
/// premises naming no layer, so this one is not: it lies in the topmost
/// layer it cites, and in none when it cites two with no order between
/// them.
fn joined() -> Result<DeductiveRule> {
    let field = |the: &str, value: &str, layer: &str| {
        json!({
            "assert": { "with": {
                "value": { "the": the, "as": "text:", "in": { "?": { "name": "in" } } }
            } },
            "where": { "this": var("this"), "value": var(value), "in": var(layer) }
        })
    };
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": "probe/joined", "as": "text:" } } },
        "when": [
            field("probe/left", "value", "left"),
            field("probe/right", "other", "right")
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// The read of `probe/joined` of `?this` as `?value`, binding the layer
/// the deduction lies in to `?where`.
fn joined_read() -> Result<Json> {
    let read = AttributeQuery::new(
        Term::from(Relation::from(
            "probe/joined".parse::<dialog_corpus::Relation>()?,
        )),
        Term::<Entity>::var("this"),
        Term::var("value"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
    .with_layer(Term::var("where"));
    Ok(serde_json::to_value(Proposition::from(read))?)
}

/// The head writing `log/joined`, the value, and `log/joined-in`, the
/// layer it was read in: the layer is used, so the read binds it.
fn joined_head() -> Json {
    json!({ "with": {
        "value": { "the": "log/joined", "as": "text:" },
        "where": { "the": "log/joined-in", "as": "Entity" }
    } })
}

/// A rule copying each `probe/joined` into `log/joined`, with the layer
/// the deduction lies in.
fn joining() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": joined_head(),
        "when": [joined_read()?]
    }))?)
}

/// `the` of `of`, `is`, into `layer`.
fn text_in(layer: &str, the: &str, of: &str, is: &str) -> Changes {
    let mut changes = Changes::new();
    changes.associate_in(
        entity(layer),
        the.parse().expect("a relation"),
        entity(of),
        Value::String(is.into()),
        Cardinality::Many,
    );
    changes
}

/// `the` of `of`, `is`, in the primary.
fn text(the: &str, of: &str, is: &str) -> Changes {
    let mut changes = Changes::new();
    changes.associate(
        the.parse().expect("a relation"),
        entity(of),
        Value::String(is.into()),
        Cardinality::Many,
    );
    changes
}

/// `id:d` joined across two session layers, which have no order, and
/// `id:e` joined in the primary.
fn joinable() -> Changes {
    let mut data = text_in("session:a", "probe/left", "id:d", "l");
    data.merge(text_in("session:b", "probe/right", "id:d", "r"));
    data.merge(text("probe/left", "id:e", "le"));
    data.merge(text("probe/right", "id:e", "re"));
    data
}

/// Two rules a peer wrote. `probe/climb` of an entity is itself plus one,
/// a recursion the tests make fail ([`fail_recursion`]). `probe/height`
/// of an entity whose `probe/kind` is `spin` is its `probe/climb`, so a
/// read of the height of such an entity fails, and of another reads no
/// recursion.
fn climbing() -> Result<[DeductiveRule; 2]> {
    let climb = |value: &str| {
        json!({
            "assert": { "with": {
                "n": { "the": "probe/climb", "as": "integer:", "cardinality": "many" }
            } },
            "where": { "this": var("this"), "n": var(value) }
        })
    };
    let deduced = |the: &str, value: &str| {
        let mut with = json!({});
        with[value] = json!({ "the": the, "as": "integer:", "cardinality": "many" });
        json!({ "with": with })
    };
    Ok([
        serde_json::from_value(json!({
            "deduce": deduced("probe/climb", "next"),
            "when": [
                climb("n"),
                {
                    "assert": "math/sum",
                    "where": { "of": var("n"), "with": 1, "is": var("next") }
                }
            ]
        }))?,
        serde_json::from_value(json!({
            "deduce": deduced("probe/height", "height"),
            "when": [
                {
                    "assert": { "with": { "kind": { "the": "probe/kind", "as": "text:" } } },
                    "where": { "this": var("this"), "kind": "spin" }
                },
                climb("height")
            ]
        }))?,
    ])
}

/// `id:d`, which climbs for ever, and `id:e`, whose `probe/height` is
/// written, in the primary.
fn climbers() -> Changes {
    let mut changes = text("probe/kind", "id:d", "spin");
    for (the, of) in [("probe/climb", "id:d"), ("probe/height", "id:e")] {
        changes.associate(
            the.parse().expect("a relation"),
            entity(of),
            Value::UnsignedInt(1),
            Cardinality::Many,
        );
    }
    changes
}

/// The read of `probe/height` of `?this` as `?value`.
fn climbed_read() -> Json {
    json!({
        "assert": { "with": {
            "value": { "the": "probe/height", "as": "integer:", "cardinality": "many" }
        } },
        "where": { "this": var("this"), "value": var("value") }
    })
}

/// The head writing `log/climbed`.
fn climbed_head() -> Json {
    json!({ "with": { "value": { "the": "log/climbed", "as": "integer:" } } })
}

/// A rule copying each `probe/height` into `log/climbed`.
fn climbed() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": climbed_head(),
        "when": [climbed_read()]
    }))?)
}

/// An evaluation error a peer's rule meets, here
/// `EvaluationError::FixpointDivergence` (its body reads [`climbing`]),
/// never fails the commit: the firing is set aside and reported, the
/// commit lands with what it staged, the well-behaved rule derives, and
/// the unrelated read answers as before. The rule's firing is evaluated
/// in full, and an evaluation in full ends at its first error, so the
/// whole firing is set aside: what it would have derived for other
/// entities is not known.
async fn full_evaluation_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = climbed()?;
    let mut rules = Changes::new();
    for deduced in climbing()? {
        deduced.assert(&mut rules);
    }
    rule.clone().assert(&mut rules);
    let branch = planted(session, peer, rules).await?;
    fail_recursion(&branch, "probe/climb");
    let unrelated = stored(&branch, session, "doc/note").await?;
    let stack = branch.stack().perform(session).await?;
    stack
        .transaction()
        .assert(climbers())
        .assert(ping("cmd:1", "doc:a"))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        stored(&branch, session, "probe/climb").await?,
        vec![format!("id:d {:?}", Value::UnsignedInt(1))],
        "what the commit staged lands"
    );
    assert_eq!(
        stored(&branch, session, "log/seen").await?,
        vec![seen("cmd:1", "doc:a")]
    );
    assert_eq!(
        stored(&branch, session, "log/climbed").await?,
        Vec::<String>::new()
    );
    let said = reasons(&own(&stack), &rule.this());
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("in full") && said[0].contains("did not converge"),
        "{said:?}"
    );
    assert_eq!(stored(&branch, session, "doc/note").await?, unrelated);
    Ok(())
}

/// A rule copying, for each ping, the `probe/height` of its target into
/// `log/climbed`. A commit touching only pings fires it seeded, one ping
/// at a time.
fn climbed_pinged() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": climbed_head(),
        "when": [
            {
                "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
                "where": { "this": var("cmd"), "target": var("this") }
            },
            climbed_read()
        ]
    }))?)
}

/// An evaluation error one seed of a firing meets sets aside that seed's
/// matches alone: one commit pings two targets, one whose height climbs
/// for ever (`EvaluationError::FixpointDivergence`) and one whose height is
/// written.
/// The second's match lands, the first's is reported, naming the row
/// that seeded it, and the commit lands with both pings.
async fn per_seed_evaluation_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = climbed_pinged()?;
    let mut rules = Changes::new();
    for deduced in climbing()? {
        deduced.assert(&mut rules);
    }
    rule.clone().assert(&mut rules);
    let branch = planted(session, peer, rules).await?;
    fail_recursion(&branch, "probe/climb");
    let unrelated = stored(&branch, session, "doc/note").await?;
    let stack = branch.stack().perform(session).await?;
    stack
        .transaction()
        .assert(climbers())
        .commit()
        .publish()
        .perform(session)
        .await?;
    stack
        .transaction()
        .assert(ping("cmd:1", "id:d"))
        .assert(ping("cmd:2", "id:e"))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        stored(&branch, session, "log/climbed").await?,
        vec![format!("id:e {:?}", Value::UnsignedInt(1))],
        "the good seed's match lands"
    );
    assert_eq!(
        stored(&branch, session, "log/seen").await?,
        vec![seen("cmd:1", "id:d"), seen("cmd:2", "id:e")]
    );
    let said = reasons(&own(&stack), &rule.this());
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("cmd:1")
            && said[0].contains("did not converge")
            && !said[0].contains("cmd:2"),
        "{said:?}"
    );
    assert_eq!(stored(&branch, session, "doc/note").await?, unrelated);
    Ok(())
}

/// A peer's deduction of `log.mark/bad` of an entity, a command that pinged
/// it, where `read` answers of the entity.
fn marked(read: Json) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "cmd": { "the": "log.mark/bad", "as": "Entity" } } },
        "when": [
            read,
            {
                "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
                "where": { "this": var("cmd"), "target": var("this") }
            }
        ]
    }))?)
}

/// A rule marking each pinged target with the command, under `last`.
fn marking() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "mark": {
            "the": "log/mark", "as": "Entity", "cardinality": "one"
        } } },
        "when": [{
            "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
            "where": { "this": var("mark"), "target": var("this") }
        }]
    }))?)
}

/// A rule marking each pinged target with the command, under `last`, as the
/// entry of `log.mark` the command names.
fn marking_entries() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "mark": {
            "the": { "domain": "log.mark", "keyed": "dictionary" },
            "as": "Entity",
            "cardinality": "one"
        } } },
        "when": [{
            "assert": { "with": {
                "target": { "the": "cmd.ping/target", "as": "Entity" },
                "entry": { "the": "cmd.ping/entry", "as": "text:" }
            } },
            "where": { "this": var("mark"), "target": var("this"), "entry": var("mark/key") }
        }]
    }))?)
}

/// What the primary stores under the entries `bad` and `good` of `log.mark`.
async fn marks<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<String>> {
    let mut marks = stored(branch, session, "log.mark/bad").await?;
    marks.extend(stored(branch, session, "log.mark/good").await?);
    Ok(marks)
}

/// A rule a peer wrote: `probe/parts` of an entity is the list of its
/// `probe/part`, by its `probe/place`, which fails a read of it where a
/// part nests as deep as a value may: the list would nest one deeper. A
/// fold reads every entity, so it fails whichever is read.
fn listing() -> Result<DeductiveRule> {
    let parts: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "probe/parts", "cardinality": "one" },
            "of": var("this"),
            "is": var("part"),
            "fold": { "apply": "list", "by": var("place") }
        }],
        "when": [
            {
                "assert": { "the": { "symbol:": "probe/part" }, "cardinality": "many" },
                "where": { "of": var("this"), "is": var("part") }
            },
            {
                "assert": { "the": { "symbol:": "probe/place" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": var("place") }
            }
        ]
    }))?;
    Ok(parts.compile()?)
}

/// `id:d`, whose `probe/part` is a list as deep as a value may be, in the
/// primary.
fn parts() -> Result<Changes> {
    let mut deepest = Value::UnsignedInt(1);
    for _ in 0..MAX_DEPTH {
        deepest = Value::Composite(Composite::list([deepest])?);
    }
    let mut changes = Changes::new();
    for (the, is) in [
        ("probe/part", deepest),
        ("probe/place", Value::UnsignedInt(1)),
    ] {
        changes.associate(the.parse()?, entity("id:d"), is, Cardinality::Many);
    }
    Ok(changes)
}

/// The read of `probe/parts` of `?this` as `?value`.
fn listed_read() -> Json {
    json!({
        "assert": { "with": {
            "value": { "the": "probe/parts", "cardinality": "one" }
        } },
        "where": { "this": var("this"), "value": var("value") }
    })
}

/// A head of cardinality one that writes the value its cell stores already
/// asks the rules deriving the cell whether a read returns it. `raising` and
/// `data` make [`marked`], which reads `read` and concludes the entry `bad`,
/// raise, saying `why`; no rule concludes the entry `good`. The bad mark is
/// stored, and a commit pings for a mark of each, one match of one rule for
/// either. The good mark lands either way. Where `lands`, so does the bad
/// one, and the deduction is the rule reported; otherwise that match alone
/// is set aside, and the rule that made it is reported. A write of the bad
/// mark by the commit itself lands in both cases, and the deduction is
/// reported.
///
/// A rule that never settles is the one whose write lands: such a rule must
/// not block a write. Any other error sets aside the match it stopped.
async fn succession_evaluation_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    (raising, read): (Vec<DeductiveRule>, Json),
    mut data: Changes,
    why: &str,
    lands: bool,
) -> Result<()> {
    let rule = marking_entries()?;
    let deduction = marked(read)?;
    let mut rules = Changes::new();
    for deduced in raising {
        deduced.assert(&mut rules);
    }
    deduction.clone().assert(&mut rules);
    rule.clone().assert(&mut rules);
    let branch = planted(session, peer, rules).await?;
    fail_recursion(&branch, "probe/climb");
    let unrelated = stored(&branch, session, "doc/note").await?;
    let stack = branch.stack().perform(session).await?;
    let mark = |mark: &str| -> Result<Changes> {
        let mut changes = Changes::new();
        changes.associate(
            "log.mark/bad".parse()?,
            entity("id:d"),
            Value::Entity(entity(mark)),
            Cardinality::One,
        );
        Ok(changes)
    };
    data.merge(mark("cmd:1")?);
    stack
        .transaction()
        .assert(data)
        .commit()
        .publish()
        .perform(session)
        .await?;
    stack
        .transaction()
        .assert(ping("cmd:1", "id:d"))
        .assert(
            the!("cmd.ping/entry")
                .of(entity("cmd:1"))
                .is("bad".to_string()),
        )
        .assert(ping("cmd:2", "id:e"))
        .assert(
            the!("cmd.ping/entry")
                .of(entity("cmd:2"))
                .is("good".to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        marks(&branch, session).await?,
        vec![seen("id:d", "cmd:1"), seen("id:e", "cmd:2")]
    );
    assert_eq!(
        stored(&branch, session, "log/seen").await?,
        vec![seen("cmd:1", "id:d"), seen("cmd:2", "id:e")]
    );
    let of_match = reasons(&own(&stack), &rule.this());
    let of_deduction = reasons(&own(&stack), &deduction.this());
    let (said, silent) = match lands {
        true => (of_deduction, of_match),
        false => (of_match, of_deduction),
    };
    assert_eq!(silent, Vec::<String>::new());
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains(why), "{said:?}");
    assert_eq!(said[0].contains("succession"), !lands, "{said:?}");
    // The commit writes the mark stored, which asks the rules, and then
    // another, which asks none and takes its place.
    for written in ["cmd:1", "cmd:3"] {
        stack
            .transaction()
            .assert(mark(written)?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        assert_eq!(
            marks(&branch, session).await?,
            vec![seen("id:d", written), seen("id:e", "cmd:2")]
        );
    }
    let said = reasons(&own(&stack), &deduction.this());
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains(why), "{said:?}");
    assert_eq!(stored(&branch, session, "doc/note").await?, unrelated);
    Ok(())
}

/// A rule copying, for each ping, the `probe/joined` of its target into
/// `log/pinged`, with the layer the deduction lies in: fired seeded, as
/// [`climbed_pinged`] is.
fn joining_pinged() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": {
            "value": { "the": "log/pinged", "as": "text:" },
            "where": { "the": "log/pinged-in", "as": "Entity" }
        } },
        "when": [
            {
                "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
                "where": { "this": var("cmd"), "target": var("this") }
            },
            joined_read()?
        ]
    }))?)
}

/// A peer's deduction of `log/mark` of an entity: the layer its
/// `probe/joined` lies in.
fn placing() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "where": { "the": "log/mark", "as": "Entity" } } },
        "when": [joined_read()?]
    }))?)
}

/// A deduction citing facts of two session layers, which have no order,
/// lies in no one layer, so a peer's rule binding its layer reads no row
/// of it, and every other row it reads (#1139): the commit lands, `id:e`,
/// joined in the primary, is copied by a rule fired in full and by one
/// fired seeded, and each target's mark is written, and written again though
/// whether that is a change reads the same deduction. What was left out is
/// reported once, of the rule that deduced it, under
/// `dialog.rule/set-aside`, naming the two layers; nothing is said of the
/// rules that read it, which fired.
async fn unplaced_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (deduced, full, seeded, mark) = (joined()?, joining()?, joining_pinged()?, marking()?);
    let mut rules = Changes::new();
    deduced.clone().assert(&mut rules);
    placing()?.assert(&mut rules);
    full.clone().assert(&mut rules);
    mark.clone().assert(&mut rules);
    let branch = planted(session, peer, rules).await?;
    let unrelated = stored(&branch, session, "doc/note").await?;
    let stack = branch.stack().perform(session).await?;
    let reported = |stack: &Stack| -> Result<()> {
        let said = reasons(&own(stack), &deduced.this());
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].contains("probe/joined")
                && said[0].contains("session:a and session:b, which have no order"),
            "{said:?}"
        );
        for rule in [&full, &seeded, &mark] {
            assert_eq!(reasons(&own(stack), &rule.this()), Vec::<String>::new());
        }
        Ok(())
    };
    stack
        .transaction()
        .assert(joinable())
        .commit()
        .publish()
        .perform(session)
        .await?;
    let copied = vec![format!("id:e {:?}", Value::String("le".into()))];
    assert_eq!(stored(&branch, session, "log/joined").await?, copied);
    reported(&stack)?;

    // Installed with nothing pinged, it copies nothing until a ping seeds
    // it.
    stack
        .transaction()
        .assert(seeded.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    // The second pings write marks stored already, which asks whether a
    // read returns them.
    for _ in 0..2 {
        stack
            .transaction()
            .assert(ping("cmd:1", "id:d"))
            .assert(ping("cmd:2", "id:e"))
            .commit()
            .publish()
            .perform(session)
            .await?;
        assert_eq!(
            stored(&branch, session, "log/mark").await?,
            vec![seen("id:d", "cmd:1"), seen("id:e", "cmd:2")],
            "each target's mark lands"
        );
    }
    assert_eq!(stored(&branch, session, "log/pinged").await?, copied);
    assert_eq!(
        stored(&branch, session, "log/seen").await?,
        vec![seen("cmd:1", "id:d"), seen("cmd:2", "id:e")]
    );
    reported(&stack)?;
    assert_eq!(stored(&branch, session, "doc/note").await?, unrelated);
    Ok(())
}

/// `cmd.step/<from>` of `n:1` plus one into `cmd.step/<to>`.
fn stepping(from: &str, to: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "next": {
            "the": format!("cmd.step/{to}"), "as": "integer:", "cardinality": "one"
        } } },
        "when": [
            {
                "assert": { "with": { "n": {
                    "the": format!("cmd.step/{from}"), "as": "integer:", "cardinality": "one"
                } } },
                "where": { "this": var("this"), "n": var("n") }
            },
            { "assert": "math/sum", "where": { "of": var("n"), "with": 1, "is": var("next") } }
        ]
    }))?)
}

/// A rule this commit installs ping-ponging with a peer's: each alone
/// settles, together they count up past the round bound, both deriving
/// every round from the two counters the commit stages. The commit is
/// not refused for the peer's rule: the peer's is set aside and reported,
/// and the commit lands with the rule it installs, which derives. A
/// commit installing a rule that does not settle by itself is still
/// refused (`self_feeding_tests.rs`).
async fn ping_pong_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let theirs = stepping("b", "a")?;
    let mut rules = Changes::new();
    theirs.clone().assert(&mut rules);
    let branch = planted(session, peer, rules).await?;
    let ours = stepping("a", "b")?;
    let installed = ours.this();
    let mut zero = Changes::new();
    for the in ["cmd.step/a", "cmd.step/b"] {
        zero.associate(
            the.parse()?,
            entity("n:1"),
            Value::SignedInt(0),
            Cardinality::One,
        );
    }
    let committed = branch
        .transaction()
        .assert(ours)
        .assert(zero)
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(committed.is_ok(), "{committed:?}");
    assert_eq!(
        stored(&branch, session, "cmd.step/b").await?,
        vec![format!("n:1 {:?}", Value::UnsignedInt(1))],
        "the rule this commit installs derives"
    );
    let bodies = stored(&branch, session, &source_attr().to_string()).await?;
    assert!(
        bodies
            .iter()
            .any(|body| body.starts_with(&installed.to_string())),
        "the rule is installed"
    );
    let said = reasons(branch.overlay(), &theirs.this());
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("did not settle"), "{said:?}");
    assert!(reasons(branch.overlay(), &installed).is_empty());
    Ok(())
}

/// A peer's rule deriving a session layer's discovery record into
/// `session:` on a branch with no stack, which opens no layer and whose
/// session store refuses the record, never fails the commit after it
/// landed: the firing is set aside and reported, and the commit returns
/// the revision it landed.
async fn bare_record_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "type": {
            "the": "dialog.layer/type", "as": "Entity", "in": "session:"
        } } },
        "when": [{
            "assert": { "with": {
                "layer": { "the": "cmd.open/layer", "as": "Entity" },
                "type": { "the": "cmd.open/type", "as": "Entity" }
            } },
            "where": { "this": var("cmd"), "layer": var("this"), "type": var("type") }
        }]
    }))?;
    let mut rules = Changes::new();
    rule.clone().assert(&mut rules);
    let branch = planted(session, peer, rules).await?;
    let mut open = Changes::new();
    open.associate(
        "cmd.open/layer".parse()?,
        entity("cmd:1"),
        Value::Entity(entity("session:x")),
        Cardinality::Many,
    );
    open.associate(
        "cmd.open/type".parse()?,
        entity("cmd:1"),
        Value::Entity(session_layer()),
        Cardinality::Many,
    );
    let committed = branch
        .transaction()
        .assert(open)
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(committed.is_ok(), "{committed:?}");
    assert_eq!(
        stored(&branch, session, "cmd.open/layer").await?,
        vec![format!("cmd:1 {:?}", Value::Entity(entity("session:x")))]
    );
    assert_eq!(
        held(branch.overlay(), "dialog.layer/type"),
        Vec::<String>::new()
    );
    let said = reasons(branch.overlay(), &rule.this());
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("dialog.layer/type"), "{said:?}");
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_sets_aside_a_reserved_attribute_a_rule_derives() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                reserved_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_refuses_installing_a_rule_writing_a_reserved_attribute() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                refuses_reserved_install_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_refuses_writing_a_durable_layers_pointer() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                refuses_pointer_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_peers_rule_deriving_a_durable_layers_pointer() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                peer_pointer_rule_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_opens_a_stack_whose_pointer_names_a_tree_it_cannot_read() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                unreadable_pointer_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_match_whose_layer_is_no_layer_it_may_write() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                per_match_layer_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_match_whose_key_is_no_text() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                per_match_key_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_firing_whose_evaluation_fails() -> Result<()>
            {
                let $root = $make;
                let (session, peer) = $session;
                full_evaluation_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_the_seed_whose_evaluation_fails()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                per_seed_evaluation_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_the_match_whose_succession_fails()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                succession_evaluation_scenario(
                    &session,
                    &peer,
                    (vec![listing()?], listed_read()),
                    parts()?,
                    "nest at most",
                    false,
                )
                .await
            }

            #[dialog_common::test]
            async fn it_lands_the_match_whose_succession_never_settles()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                succession_evaluation_scenario(
                    &session,
                    &peer,
                    (climbing()?.into(), climbed_read()),
                    climbers(),
                    "did not converge",
                    true,
                )
                .await
            }

            #[dialog_common::test]
            async fn it_leaves_out_and_reports_a_deduction_in_no_one_layer()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                unplaced_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_peers_rule_ping_ponging_with_one_being_installed()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                ping_pong_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_discovery_record_a_rule_derives_on_a_bare_branch()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                bare_record_scenario(&session, &peer).await
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser
// a branch is kept in IndexedDB and OPFS, and the web run of the
// `volatile` cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
