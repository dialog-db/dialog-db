//! What a layer is, read from its name, with nothing declared.
//!
//! A session layer, `session:<name>`, and a channel, `channel:<name>`,
//! exist by name: the first write into one makes it, and a read of one
//! nothing wrote into reads nothing, with no error. A name under no
//! layer scheme is refused when a rule naming it is installed, and,
//! named at run time, is read as empty and takes no write. A write that
//! names no layer lands in the primary. A rule body is read from the
//! primary and the session layers, never from a channel. Run on the
//! volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Changes, Entity, Fact, Selector, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeQuery, ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule,
    InductiveRule, Parameters,
};
use dialog_query::{Term, the};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::rules::source_attr;
use crate::{Branch, CommitError, Ephemeral, QueryLayer, Stack, session_layer};

/// `ui/selected` of every entity, read from `layer`.
fn flags_in(layer: Term<Entity>) -> AttributeQuery {
    AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(
            "ui/selected"
                .parse::<dialog_corpus::Relation>()
                .expect("a relation"),
        ))
        .of(Term::<Entity>::var("of"))
        .is(Term::<bool>::var("is")),
    )
    .with_layer(layer)
}

/// `ui/selected` of `doc`, true.
fn flag(doc: &Entity) -> impl dialog_corpus::Statement + use<> {
    the!("ui/selected").of(doc.clone()).is(true)
}

/// The entities `query` reads `ui/selected` of through `stack`, sorted.
async fn flagged<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    layer: Term<Entity>,
) -> Result<Vec<String>> {
    let claims: Vec<dialog_query::Claim> = stack
        .query()
        .select(flags_in(layer))
        .perform(env)
        .try_vec()
        .await?;
    let mut of: Vec<String> = claims.iter().map(|claim| claim.of.to_string()).collect();
    of.sort();
    Ok(of)
}

/// The facts of `the` on `of` committed to `branch`'s tree.
async fn committed<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    the: &str,
    of: &Entity,
) -> Result<Vec<Fact>> {
    let selector: Selector<Constrained> = Selector::new()
        .of(of.clone())
        .the(the.parse::<dialog_corpus::Relation>()?);
    Ok(branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(env)
        .await?
        .try_collect()
        .await?)
}

/// The values of `the` on `of` `memory` holds.
fn held(memory: &Ephemeral, the: &str, of: &Entity) -> Result<Vec<dialog_corpus::Value>> {
    Ok(memory
        .scan(
            &Selector::new()
                .the(the.parse::<dialog_corpus::Relation>()?)
                .of(of.clone()),
        )
        .into_iter()
        .map(|fact| fact.is)
        .collect())
}

/// The stack's own layer, `session:`.
fn own(stack: &Stack) -> Ephemeral {
    stack
        .layer(&session_layer())
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("every stack holds its own layer")
}

/// A session layer and a channel nothing mentioned before take a write
/// and read it back: the session layer through the stack's query, the
/// channel on its outside end. A read of a session layer or a channel
/// nothing wrote into reads nothing, and is no error; it makes no layer.
async fn by_name_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let (tab, mail): (Entity, Entity) = ("session:tab".parse()?, "channel:mail".parse()?);
    let (never, unheard): (Entity, Entity) = ("session:never".parse()?, "channel:never".parse()?);
    let layers = stack.layers();
    assert!(stack.layer(&tab).is_none() && stack.layer(&mail).is_none());

    for layer in [&never, &unheard] {
        assert!(
            flagged(&stack, operator, Term::from(layer.clone()))
                .await?
                .is_empty(),
            "{layer} reads nothing"
        );
    }
    assert_eq!(stack.layers(), layers, "a read makes no layer");

    let (one, two): (Entity, Entity) = ("doc:1".parse()?, "doc:2".parse()?);
    stack
        .assert(flag(&one).at(tab.clone()))
        .assert(flag(&two).at(mail.clone()))
        .perform(operator)
        .await?;

    assert_eq!(
        flagged(&stack, operator, Term::from(tab.clone())).await?,
        vec![one.to_string()],
        "the session layer reads back its write"
    );
    let memory = stack
        .layer(&tab)
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("the write made the session layer");
    assert_eq!(held(&memory, "ui/selected", &one)?.len(), 1);
    let mut arrived = stack
        .arrivals(&mail, flags_in(Term::from(mail.clone())))
        .expect("a channel");
    let mail_flags: Vec<String> = arrived
        .poll(operator)
        .await?
        .iter()
        .map(|claim| claim.of.to_string())
        .collect();
    assert_eq!(
        mail_flags,
        vec![two.to_string()],
        "the channel's outside end reads its write"
    );
    for doc in [&one, &two] {
        assert!(
            committed(&branch, operator, "ui/selected", doc)
                .await?
                .is_empty(),
            "{doc} is in no tree"
        );
    }
    assert!(held(&own(&stack), "ui/selected", &one)?.is_empty());

    for layer in [&never, &unheard] {
        assert!(
            flagged(&stack, operator, Term::from(layer.clone()))
                .await?
                .is_empty(),
            "{layer} still reads nothing"
        );
    }
    assert!(stack.layer(&never).is_none() && stack.layer(&unheard).is_none());
    Ok(())
}

/// A layer named at run time under no layer scheme reads nothing and
/// takes no write: a query bound to it is empty, and an assertion into it
/// writes into no store, neither the primary's tree, its overlay,
/// `session:`, a session layer, nor a layer of that name. The same
/// assertion into a session layer lands there.
async fn unknown_at_run_time_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let tab: Entity = "session:tab".parse()?;
    let (one, two): (Entity, Entity) = ("doc:1".parse()?, "doc:2".parse()?);
    stack
        .assert(flag(&one).at(tab.clone()))
        .perform(operator)
        .await?;
    let memory = stack
        .layer(&tab)
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("the write made the session layer");
    assert_eq!(held(&memory, "ui/selected", &one)?.len(), 1);

    for name in ["mail:box", "control:", "control:mail", "did:key:z6Mk"] {
        let unknown: Entity = name.parse()?;
        assert!(
            flagged(&stack, operator, Term::from(unknown.clone()))
                .await?
                .is_empty(),
            "{name}: a read matches nothing"
        );

        let (head, overlay, sequence, rows, layers) = (
            branch.revision(),
            branch.overlay().export(),
            own(&stack).revision().sequence,
            memory.export(),
            stack.layers(),
        );
        stack
            .assert(flag(&two).at(unknown.clone()))
            .perform(operator)
            .await?;
        branch.refresh(operator).await?;

        assert_eq!(branch.revision(), head, "{name}: the primary did not move");
        assert!(
            committed(&branch, operator, "ui/selected", &two)
                .await?
                .is_empty(),
            "{name}: not in the tree"
        );
        assert_eq!(
            branch.overlay().export(),
            overlay,
            "{name}: nor in the overlay"
        );
        assert_eq!(memory.export(), rows, "{name}: nor in the session layer");
        let own = own(&stack);
        assert!(
            held(&own, "ui/selected", &two)?.is_empty(),
            "{name}: nor in session:"
        );
        assert!(
            own.scan(&Selector::new().of(unknown.clone())).is_empty(),
            "{name}: session: records no revision of it"
        );
        assert_eq!(
            own.revision().sequence,
            sequence,
            "{name}: session: took no instant"
        );
        assert_eq!(stack.layers(), layers, "{name}: no layer of its name");
        assert!(stack.layer(&unknown).is_none());
        assert_eq!(
            flagged(&stack, operator, Term::var("where")).await?,
            vec![one.to_string()],
            "{name}: no layer reads the flag written into it"
        );
    }
    Ok(())
}

/// What `rule` is refused with when installed through `branch`, and
/// through a stack into `session:`, with nothing stored by the refusal:
/// the primary does not move, its overlay and `session:` stay as they
/// were, and the rule's body is stored nowhere.
async fn refused_install<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: InductiveRule,
    layer: &Entity,
) -> Result<()> {
    let identity = rule.this();
    let head = branch.revision();
    let refused = branch
        .transaction()
        .assert(rule.clone())
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::UnknownLayer { rule, layer: named })
                if *rule == identity && named == layer
        ),
        "{layer}: {:?}",
        refused.err()
    );
    branch.refresh(operator).await?;
    assert_eq!(branch.revision(), head, "{layer}: the primary did not move");
    assert!(branch.overlay().is_empty(), "{layer}: nor its overlay");
    let selector: Selector<Constrained> = Selector::new().of(identity.clone()).the(source_attr());
    let stored: Vec<Fact> = branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(operator)
        .await?
        .try_collect()
        .await?;
    assert!(stored.is_empty(), "{layer}: no body stored");

    let stack = branch.stack().perform(operator).await?;
    let own = own(&stack);
    let (rows, sequence) = (own.export(), own.revision().sequence);
    let refused = stack
        .transaction()
        .assert(rule.at(session_layer()))
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::UnknownLayer { layer: named, .. }) if named == layer
        ),
        "{layer} through a stack: {:?}",
        refused.err()
    );
    assert_eq!(own.export(), rows, "{layer}: session: holds no body");
    assert_eq!(own.revision().sequence, sequence);
    branch.refresh(operator).await?;
    assert_eq!(branch.revision(), head);
    Ok(())
}

/// A rule naming, in a head or a premise, a layer under no layer scheme
/// is refused at install with [`CommitError::UnknownLayer`], and
/// nothing is stored. A rule naming `channel:<name>` and
/// `session:<name>` is installed.
async fn unknown_at_install_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let head_in = |layer: &str| -> Result<InductiveRule> {
        Ok(serde_json::from_value(serde_json::json!({
            "assert!": {
                "with": { "seen": { "the": "log/seen", "as": "Entity", "in": layer } }
            },
            "when": [
                {
                    "assert": {
                        "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "target": { "?": { "name": "seen" } }
                    }
                }
            ]
        }))?)
    };
    let premise_in = |layer: &str| -> Result<InductiveRule> {
        Ok(serde_json::from_value(serde_json::json!({
            "assert!": {
                "with": { "seen": { "the": "log/seen", "as": "Entity" } }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "target": { "the": "cmd.ping/target", "as": "Entity", "in": layer }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "target": { "?": { "name": "seen" } }
                    }
                }
            ]
        }))?)
    };
    for name in ["mail:box", "control:"] {
        let layer: Entity = name.parse()?;
        refused_install(&branch, operator, head_in(name)?, &layer).await?;
        refused_install(&branch, operator, premise_in(name)?, &layer).await?;
    }
    for name in ["channel:mail", "session:tab", "memory:"] {
        branch
            .transaction()
            .assert(head_in(name)?)
            .assert(premise_in(name)?)
            .commit()
            .publish()
            .perform(operator)
            .await?;
    }
    Ok(())
}

/// The concept a document's label is read by: `doc/label`, one text.
fn labelled() -> ConceptDescriptor {
    serde_json::from_value(serde_json::json!({
        "with": { "label": { "the": "doc/label", "as": "text:", "cardinality": "one" } }
    }))
    .expect("a concept")
}

/// `doc/label` of a document is its `doc/title`.
fn label_rule() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": {
            "with": { "label": { "the": "doc/label", "as": "text:", "cardinality": "one" } }
        },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "label" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// The labels `query` reads, as `entity label` text, sorted.
async fn labels<S: PeerSpace>(
    query: QueryLayer<'_>,
    env: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("label".into(), Term::var("label"));
    let rows: Vec<ConceptConclusion> = query
        .select(ConceptQuery {
            predicate: labelled(),
            terms,
        })
        .perform(env)
        .try_vec()
        .await?;
    let mut labels: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            let label = row.source().value_of("label")?;
            Some(format!("{} {label:?}", row.entity()))
        })
        .collect();
    labels.sort();
    Ok(labels)
}

/// A rule recording, in `session:state`, the label of every document
/// whose `doc/label` a dispatch reads: what fires when the label rule
/// runs during a dispatch.
fn watch_labels() -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": {
            "with": {
                "seen": { "the": "log/labelled", "as": "Text", "pick": "last", "in": "session:state" }
            }
        },
        "when": [
            {
                "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } } }
            },
            {
                "assert": {
                    "with": {
                        "label": { "the": "doc/label", "as": "text:", "cardinality": "one" }
                    }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "label": { "?": { "name": "seen" } }
                }
            }
        ]
    }))?)
}

/// The labels `stack`'s `session:state` recorded, as `entity label`
/// text, sorted; none while no dispatch made the layer.
fn recorded(stack: &Stack) -> Vec<String> {
    let Some(state) = stack
        .layer(&"session:state".parse().expect("a layer"))
        .and_then(|layer| layer.ephemeral().cloned())
    else {
        return Vec::new();
    };
    let mut rows: Vec<String> = state
        .scan(&Selector::new().the("log/labelled".parse().expect("a relation")))
        .into_iter()
        .map(|fact| format!("{} {:?}", fact.of, fact.is))
        .collect();
    rows.sort();
    rows
}

/// A rule written into a channel does not run: the channel takes its
/// body for the tick, the stack's query derives nothing through it, and
/// the next dispatch, which reads the tick beside a title the rule would
/// label, labels nothing. The same rule written into a session layer
/// nothing mentioned before runs: the next dispatch's title is labelled,
/// and the stack's query derives through it.
async fn channel_rules_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let notes: Entity = "doc:notes".parse()?;
    branch
        .transaction()
        .assert(the!("doc/title").of(notes.clone()).is("Notes".to_string()))
        .assert(watch_labels()?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let mail: Entity = "channel:mail".parse()?;
    let rule = label_rule()?;
    let identity = rule.this();
    let title = |doc: &Entity, text: &str| the!("doc/title").of(doc.clone()).is(text.to_string());
    let (mailed, sessioned): (Entity, Entity) = ("doc:mailed".parse()?, "doc:sessioned".parse()?);

    let mut arrived = stack.arrivals_rows(&mail).expect("a channel");
    stack
        .transaction()
        .assert(rule.clone().at(mail.clone()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert!(
        arrived
            .rows()
            .iter()
            .any(|fact| fact.of == identity && fact.the == source_attr()),
        "the channel took the rule's body"
    );
    assert!(
        labels(stack.query(), operator).await?.is_empty(),
        "the stack's query derives nothing through it"
    );
    // The next dispatch reads the channel's tick, the rule's body among
    // its rows, beside a title the rule would label.
    stack
        .assert(title(&mailed, "Mailed"))
        .perform(operator)
        .await?;
    assert!(
        recorded(&stack).is_empty(),
        "the dispatch reading the channel's tick labelled nothing: {:?}",
        recorded(&stack)
    );
    assert!(labels(stack.query(), operator).await?.is_empty());

    let tab: Entity = "session:tab".parse()?;
    stack
        .transaction()
        .assert(rule.at(tab))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    stack
        .assert(title(&sessioned, "Sessioned"))
        .perform(operator)
        .await?;
    assert!(
        recorded(&stack).contains(&format!("{sessioned} String(\"Sessioned\")")),
        "a dispatch after it was written into a session layer ran it: {:?}",
        recorded(&stack)
    );
    assert_eq!(
        labels(stack.query(), operator).await?,
        vec![
            format!("{mailed} String(\"Mailed\")"),
            format!("{notes} String(\"Notes\")"),
            format!("{sessioned} String(\"Sessioned\")"),
        ],
        "and the stack's query derives through it"
    );
    Ok(())
}

/// A write naming no layer, and a rule head whose descriptor names
/// none, land in the primary's tree, with session layers held.
async fn layerless_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let mark: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": {
            "with": { "note": { "the": "doc/note", "as": "Text", "pick": "last" } }
        },
        "when": [
            {
                "assert": {
                    "with": {
                        "doc": { "the": "cmd.mark/doc", "as": "Entity" },
                        "note": { "the": "cmd.mark/note", "as": "Text" }
                    }
                },
                "where": {
                    "doc": { "?": { "name": "this" } },
                    "note": { "?": { "name": "note" } }
                }
            }
        ]
    }))?;
    branch
        .transaction()
        .assert(mark)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let tab: Entity = "session:tab".parse()?;
    let doc: Entity = "doc:1".parse()?;
    stack
        .assert(flag(&doc).at(tab.clone()))
        .perform(operator)
        .await?;

    stack
        .assert(the!("doc/title").of(doc.clone()).is("Notes".to_string()))
        .perform(operator)
        .await?;
    let mut marked = Changes::new();
    let command: Entity = "cmd:1".parse()?;
    the!("cmd.mark/doc")
        .of(command.clone())
        .is(doc.clone())
        .assert(&mut marked);
    the!("cmd.mark/note")
        .of(command)
        .is("hi".to_string())
        .assert(&mut marked);
    stack.invoke(marked).perform(operator).await?;
    branch.refresh(operator).await?;

    for the in ["doc/title", "doc/note"] {
        assert_eq!(
            committed(&branch, operator, the, &doc).await?.len(),
            1,
            "{the} lands in the primary's tree"
        );
        for layer in [session_layer(), tab.clone()] {
            let memory = stack
                .layer(&layer)
                .and_then(|layer| layer.ephemeral().cloned())
                .expect("a session layer");
            assert!(
                held(&memory, the, &doc)?.is_empty(),
                "{the} is in no session layer: {layer}"
            );
        }
    }
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_writes_and_reads_a_layer_by_its_name_alone() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                by_name_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reads_nothing_and_writes_nothing_in_a_layer_of_no_scheme() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                unknown_at_run_time_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_refuses_a_rule_naming_a_layer_of_no_scheme() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                unknown_at_install_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_runs_no_rule_written_into_a_channel() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                channel_rules_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_lands_what_names_no_layer_in_the_primary() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                layerless_scenario(&session, &peer).await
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
