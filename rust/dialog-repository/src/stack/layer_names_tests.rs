//! What a layer is, read from its name, with nothing declared.
//!
//! A session layer, `session:<name>`, and a channel, `channel:<name>`,
//! exist by name: the first write into one makes it, and a read of one
//! nothing wrote into reads nothing, with no error. A name under no
//! layer scheme is refused when a rule naming it is installed, and,
//! named at run time, is read as empty and takes no write. A write that
//! names no layer lands in the primary. A rule body is read from the
//! primary, the durable layers and the session layers, never from a
//! channel. Run on the
//! volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::result;

use anyhow::{Context as _, Result};
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, Relation, Selector, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::canonical::Label;
use dialog_query::{
    AttributeQuery, ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule,
    InductiveRule, Parameters,
};
use dialog_query::{Term, the};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::error::set_aside_attr;
use crate::rules::source_attr;
use crate::{
    Branch, CommitError, Ephemeral, LegacyType, OrderedLayer, QueryLayer, Revision, Stack,
    session_layer,
};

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
        for rule in layer_term_rules(name)? {
            refused_install(&branch, operator, rule, &layer).await?;
        }
    }
    // A rule naming both, `control:` in its head and `mail:box` in a
    // premise, is refused for the first a commit reads, the head's.
    refused_install(&branch, operator, control_and_mail()?, &"control:".parse()?).await?;
    for name in ["channel:mail", "session:tab", "memory:"] {
        let mut transaction = branch
            .transaction()
            .assert(head_in(name)?)
            .assert(premise_in(name)?);
        for rule in layer_term_rules(name)? {
            transaction = transaction.assert(rule);
        }
        transaction.commit().publish().perform(operator).await?;
    }
    Ok(())
}

/// Inductive rules naming `layer` in a premise's term rather than in a
/// descriptor: an attribute premise's `in` under `when`, one under
/// `unless`, the side of an equality setting an attribute premise's
/// layer variable, the `is` of a `coalesce` whose `source` is one, and
/// the `of` of a `dialog/revision-slot` whose `is` is one, and its `is`
/// where its `of` is;
/// and a rule naming it in the `in` of a field of a concept a concept
/// premise's field conforms to.
fn layer_term_rules(layer: &str) -> Result<Vec<InductiveRule>> {
    let mut rules = premise_term_rules(layer)?;
    rules.extend(conformed_rules(layer)?);
    Ok(rules)
}

/// Inductive rules naming `layer` where a field of a concept premise
/// conforms to a concept whose field reads it. A head's field conforming
/// to one names no layer: a head is a set of writes, and a write does
/// not conform, so the conformance is no part of the rule it compiles to.
fn conformed_rules(layer: &str) -> Result<Vec<InductiveRule>> {
    let titled = serde_json::json!({
        "with": { "title": { "the": "doc/title", "as": "Text", "in": layer } }
    });
    Ok(vec![serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "titled": { "the": "log/titled", "as": "Entity" } } },
        "when": [{
            "assert": { "with": { "target": {
                "the": "cmd.ping/target", "as": "Entity", "conforms": titled
            } } },
            "where": { "this": { "?": { "name": "this" } }, "target": { "?": { "name": "titled" } } }
        }]
    }))?])
}

/// Inductive rules naming `layer` in a premise's term: see
/// [`layer_term_rules`].
fn premise_term_rules(layer: &str) -> Result<Vec<InductiveRule>> {
    let seen = serde_json::json!({ "with": { "seen": { "the": "log/seen", "as": "Entity" } } });
    let at = serde_json::json!({ "?": { "name": "at" } });
    Ok(vec![
        serde_json::from_value(serde_json::json!({
            "assert!": seen,
            "when": [attribute_read("cmd.ping/target", "seen", layer)]
        }))?,
        serde_json::from_value(serde_json::json!({
            "assert!": seen,
            "when": [{
                "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
                "where": { "this": { "?": { "name": "this" } }, "target": { "?": { "name": "seen" } } }
            }],
            "unless": [attribute_read("cmd.ping/cancel", "", layer)]
        }))?,
        serde_json::from_value(serde_json::json!({
            "assert!": seen,
            "when": [
                attribute_read("cmd.ping/target", "seen", at.clone()),
                { "assert": "==", "where": { "this": at, "is": layer } }
            ]
        }))?,
        serde_json::from_value(serde_json::json!({
            "assert!": seen,
            "when": [
                attribute_read("cmd.ping/target", "seen", at.clone()),
                { "assert": "coalesce", "where": { "source": at.clone(), "fallback": "memory:", "is": layer } }
            ]
        }))?,
        serde_json::from_value(serde_json::json!({
            "assert!": seen,
            "when": [
                attribute_read("cmd.ping/target", "seen", at.clone()),
                { "assert": "dialog/revision-slot", "where": { "of": { "entity:": layer }, "is": at.clone() } }
            ]
        }))?,
        serde_json::from_value(serde_json::json!({
            "assert!": seen,
            "when": [
                attribute_read("cmd.ping/target", "seen", at.clone()),
                { "assert": "dialog/revision-slot", "where": { "of": at, "is": { "entity:": layer } } }
            ]
        }))?,
    ])
}

/// An inductive rule whose head writes into `control:` and whose premise
/// reads `mail:box`.
fn control_and_mail() -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "both": { "the": "log/both", "as": "Entity", "in": "control:" } } },
        "when": [attribute_read("cmd.ping/target", "both", "mail:box")]
    }))?)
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

/// `the` of `of`, `is`, as `changes` hold it, under cardinality many.
fn associate(changes: &mut Changes, the: Relation, of: &Entity, is: Value) {
    changes.associate(the, of.clone(), is, Cardinality::Many);
}

/// What an earlier release's schema declares, read by a stack opened on
/// it: a session layer and a channel declared under names whose scheme
/// does not say that type are listed with what they were declared as,
/// and the stack opens, building nothing for them. A session layer and
/// a channel declared under their own scheme are what their name says,
/// and are not listed. A stack on a schema declaring none lists none.
async fn legacy_declarations_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    assert!(
        branch
            .stack()
            .perform(operator)
            .await?
            .legacy_layers()
            .is_empty(),
        "a schema declaring none lists none"
    );
    let typed = |kind: &str| -> Result<Value> { Ok(Value::Entity(kind.parse()?)) };
    let mut declared = Changes::new();
    for (layer, kind) in [
        ("mail:box", "channel:"),
        ("control:mail", "channel:"),
        ("tab:1", "session:"),
        ("session:tab", "session:"),
        ("channel:mail", "channel:"),
    ] {
        associate(
            &mut declared,
            crate::layer_type_attr(),
            &layer.parse()?,
            typed(kind)?,
        );
    }
    // Committed by a replica on the earlier release, and synced here.
    arrive(&branch, operator, declared).await?;
    branch.refresh(operator).await?;
    // And one held in the primary's overlay, as a store an earlier
    // release wrote holds it: this release refuses such a write to the
    // overlay, so it is planted unguarded.
    let mut overlaid = Changes::new();
    associate(
        &mut overlaid,
        crate::layer_type_attr(),
        &"inbox:".parse()?,
        typed("channel:")?,
    );
    branch.overlay().apply_unguarded(overlaid)?;

    let stack = branch.stack().perform(operator).await?;
    let legacy: Vec<(String, LegacyType)> = stack
        .legacy_layers()
        .iter()
        .map(|legacy| (legacy.layer.to_string(), legacy.declared))
        .collect();
    assert_eq!(
        legacy,
        vec![
            ("control:mail".to_string(), LegacyType::Channel),
            ("inbox:".to_string(), LegacyType::Channel),
            ("mail:box".to_string(), LegacyType::Channel),
            ("tab:1".to_string(), LegacyType::Session),
        ]
    );
    for name in [
        "mail:box",
        "control:mail",
        "tab:1",
        "inbox:",
        "session:tab",
        "channel:mail",
    ] {
        assert!(
            stack.layer(&name.parse()?).is_none(),
            "{name}: nothing is built for a declaration"
        );
    }
    Ok(())
}

/// An inductive rule runs from a session layer as from the primary
/// (maintainer, 2026-12-13): one written into a session layer is held
/// there and fires on a later dispatch, as the same rule written into the
/// primary does. A deductive rule in a session layer runs too (see
/// [`channel_rules_scenario`]); every layer is pinned in
/// `rule_layers_tests.rs`.
async fn inductive_in_session_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let (tab, out): (Entity, Entity) = ("session:tab".parse()?, "session:out".parse()?);
    let seen_into = |the: &str| -> Result<InductiveRule> {
        Ok(serde_json::from_value(serde_json::json!({
            "assert!": {
                "with": { "seen": { "the": the, "as": "Entity", "in": "session:out" } }
            },
            "when": [{
                "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "target": { "?": { "name": "seen" } }
                }
            }]
        }))?)
    };
    let in_session = seen_into("log/in-session")?;
    let identity = in_session.this();
    stack
        .transaction()
        .assert(in_session.at(tab.clone()))
        .assert(seen_into("log/in-primary")?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let tab_memory = stack
        .layer(&tab)
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("the rule's write made the session layer");
    assert!(
        !tab_memory
            .scan(&Selector::new().of(identity).the(source_attr()))
            .is_empty(),
        "the session layer holds the rule's body"
    );

    let target: Entity = "doc:t".parse()?;
    stack
        .assert(
            the!("cmd.ping/target")
                .of("cmd:1".parse::<Entity>()?)
                .is(target.clone()),
        )
        .perform(operator)
        .await?;
    let out = stack
        .layer(&out)
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("the rule in the primary wrote into session:out");
    let fired = |the: &str| -> Result<Vec<Value>> {
        Ok(out
            .scan(&Selector::new().the(the.parse::<dialog_corpus::Relation>()?))
            .into_iter()
            .map(|fact| fact.is)
            .collect())
    };
    assert_eq!(
        fired("log/in-primary")?,
        vec![Value::Entity(target)],
        "the rule in the primary fired"
    );
    assert_eq!(
        fired("log/in-session")?,
        vec![Value::Entity("doc:t".parse()?)],
        "and so did the rule in the session layer"
    );
    Ok(())
}

/// The labels concept, as a query.
fn label_query() -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("label".into(), Term::var("label"));
    ConceptQuery {
        predicate: labelled(),
        terms,
    }
}

/// A stack transaction's own query, before it commits, reads its staged
/// writes, and a deductive rule staged into a channel is not among the
/// rules it runs: the title staged beside it is labelled by nothing.
/// The same rule staged into a session layer is run.
async fn staged_channel_rule_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let doc: Entity = "doc:1".parse()?;
    let title = || the!("doc/title").of(doc.clone()).is("T".to_string());
    let read = |rows: Vec<ConceptConclusion>| -> Vec<String> {
        let mut labels: Vec<String> = rows
            .iter()
            .filter_map(|row| {
                let label = row.source().value_of("label")?;
                Some(format!("{} {label:?}", row.entity()))
            })
            .collect();
        labels.sort();
        labels
    };

    let mailed = stack
        .transaction()
        .assert(label_rule()?.at("channel:mail".parse::<Entity>()?))
        .assert(title());
    let rows = mailed
        .query()
        .select(label_query())
        .perform(operator)
        .try_vec()
        .await?;
    assert!(read(rows).is_empty(), "no rule staged into a channel runs");

    let sessioned = stack
        .transaction()
        .assert(label_rule()?.at("session:tab".parse::<Entity>()?))
        .assert(title());
    let rows = sessioned
        .query()
        .select(label_query())
        .perform(operator)
        .try_vec()
        .await?;
    assert_eq!(
        read(rows),
        vec![format!("{doc} String(\"T\")")],
        "one staged into a session layer runs"
    );
    Ok(())
}

/// A rule body written into a session layer is judged as one written
/// into the primary is: bytes that are no rule are refused with
/// [`CommitError::InvalidRule`], and nothing is written: no layer is
/// created, `session:` takes no instant, the primary does not move. A
/// channel runs no rule, so a body written into one is not judged: it is
/// the channel's data for its tick, and the write lands
/// (`rule_layers_tests.rs` pins that nothing runs or reports it).
async fn invalid_body_in_layers_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let junk: Entity = "rule:junk".parse()?;
    let written = |name: &str| -> Result<Changes> {
        let mut changes = Changes::new();
        changes.associate_in(
            name.parse()?,
            source_attr(),
            junk.clone(),
            Value::Bytes(vec![1, 2, 3]),
            Cardinality::One,
        );
        Ok(changes)
    };
    for name in ["session:tab", "session:", "memory:"] {
        let changes = written(name)?;
        let (head, layers, own) = (branch.revision(), stack.layers(), own(&stack));
        let (rows, sequence) = (own.export(), own.revision().sequence);
        let refused = stack.invocation().assert(changes).perform(operator).await;
        assert!(
            matches!(&refused, Err(CommitError::InvalidRule { rule, .. }) if *rule == junk),
            "{name}: {:?}",
            refused.err()
        );
        branch.refresh(operator).await?;
        assert_eq!(branch.revision(), head, "{name}: the primary did not move");
        assert_eq!(stack.layers(), layers, "{name}: no layer created");
        assert_eq!(own.export(), rows, "{name}: session: holds nothing new");
        assert_eq!(
            own.revision().sequence,
            sequence,
            "{name}: nor took an instant"
        );
    }
    let mail: Entity = "channel:mail".parse()?;
    let mut arrived = stack.arrivals_rows(&mail).expect("a channel");
    stack
        .invocation()
        .assert(written("channel:mail")?)
        .perform(operator)
        .await?;
    assert!(
        arrived
            .rows()
            .iter()
            .any(|fact| fact.of == junk && fact.the == source_attr()),
        "channel:mail took the body as data"
    );
    Ok(())
}

/// A branch with no stack holds the primary, the loopback and
/// `session:`, its overlay, and no other layer: a write the commit
/// stages itself into `channel:<name>`, `session:<name>` or an
/// undeclared `memory:<name>` through it is refused with
/// [`CommitError::UnboundLayer`], its writer being there to act, and
/// nothing is written. One into the loopback is not refused. (A rule's
/// head into one of these is set aside instead,
/// [`no_stack_rule_head_scenario`].)
async fn no_stack_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let doc: Entity = "doc:1".parse()?;
    for name in ["channel:x", "session:x", "memory:x"] {
        let head = branch.revision();
        let refused = branch
            .transaction()
            .assert(the!("doc/title").of(doc.clone()).is("T".to_string()))
            .assert(flag(&doc).at(name.parse::<Entity>()?))
            .commit()
            .publish()
            .perform(operator)
            .await;
        assert!(
            matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if layer == name),
            "{name}: {:?}",
            refused.err()
        );
        branch.refresh(operator).await?;
        assert_eq!(branch.revision(), head, "{name}: the primary did not move");
        assert!(branch.overlay().is_empty(), "{name}: nor its overlay");
        assert!(
            committed(&branch, operator, "doc/title", &doc)
                .await?
                .is_empty(),
            "{name}: the write beside it is not committed"
        );
    }
    let looped = branch
        .transaction()
        .assert(the!("doc/title").of(doc.clone()).is("T".to_string()))
        .assert(flag(&doc).at(crate::channel_layer()))
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        !matches!(looped, Err(CommitError::UnboundLayer { .. })),
        "the loopback: {:?}",
        looped.err()
    );
    Ok(())
}

/// A subscription over every layer, and one bound to a session layer
/// nothing wrote yet, take the write that creates the layer once, and
/// so a later dispatch creating a second layer beside a write into the
/// first. Subscribing and polling create no layer, and creating one is
/// maintained, never recomputed.
async fn first_write_subscription_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    // A branch that held nothing is asked anew once it holds something.
    branch
        .transaction()
        .assert(
            the!("doc/title")
                .of("doc:0".parse::<Entity>()?)
                .is("T".to_string()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let stack = branch.stack().perform(operator).await?;
    let (fresh, other): (Entity, Entity) = ("session:fresh".parse()?, "session:other".parse()?);
    let mut every = stack.subscription(flags_in(Term::var("where")));
    let mut bound = stack.subscription(flags_in(Term::from(fresh.clone())));
    every.poll(operator).await?;
    bound.poll(operator).await?;
    assert!(every.results().is_empty() && bound.results().is_empty());
    assert!(stack.layer(&fresh).is_none(), "subscribing made no layer");
    let recomputes = (every.recomputes(), bound.recomputes());

    let docs: Vec<Entity> = ["doc:1", "doc:2", "doc:3"]
        .iter()
        .map(|doc| doc.parse())
        .collect::<Result<_, _>>()?;
    stack
        .assert(flag(&docs[0]).at(fresh.clone()))
        .perform(operator)
        .await?;
    every.poll(operator).await?;
    bound.poll(operator).await?;
    assert_eq!(every.results().len(), 1, "every: {:?}", every.results());
    assert_eq!(bound.results().len(), 1, "bound: {:?}", bound.results());

    stack
        .assert(flag(&docs[1]).at(other.clone()))
        .assert(flag(&docs[2]).at(fresh.clone()))
        .perform(operator)
        .await?;
    every.poll(operator).await?;
    bound.poll(operator).await?;
    assert_eq!(every.results().len(), 3, "every: {:?}", every.results());
    assert_eq!(bound.results().len(), 2, "bound: {:?}", bound.results());
    assert!(every.poll(operator).await?.is_none(), "nothing more moved");
    assert_eq!(
        (every.recomputes(), bound.recomputes()),
        recomputes,
        "a created layer is maintained"
    );
    Ok(())
}

/// A subscription derived by a deductive rule in the primary takes a
/// title first written into a session layer the write creates.
async fn rule_derived_subscription_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(label_rule()?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let mut subscription = stack.subscription(label_query());
    subscription.poll(operator).await?;
    assert!(subscription.results().is_empty());
    let doc: Entity = "doc:1".parse()?;
    stack
        .assert(
            the!("doc/title")
                .of(doc.clone())
                .is("Fresh".to_string())
                .at("session:fresh".parse::<Entity>()?),
        )
        .perform(operator)
        .await?;
    subscription.poll(operator).await?;
    let labels: Vec<String> = subscription
        .results()
        .iter()
        .filter_map(|row| {
            let label = row.source().value_of("label")?;
            Some(format!("{} {label:?}", row.entity()))
        })
        .collect();
    assert_eq!(labels, vec![format!("{doc} String(\"Fresh\")")]);
    Ok(())
}

/// Two dispatches at once, through clones of one stack, each writing a
/// session layer nothing wrote before, create it once, and both writes
/// land in it.
async fn concurrent_creation_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let race: Entity = "session:race".parse()?;
    let (a, b): (Entity, Entity) = ("doc:a".parse()?, "doc:b".parse()?);
    let (one, two) = (stack.clone(), stack.clone());
    let (first, second) = futures_util::join!(
        one.assert(flag(&a).at(race.clone())).perform(operator),
        two.assert(flag(&b).at(race.clone())).perform(operator),
    );
    first?;
    second?;
    assert_eq!(
        stack
            .layers()
            .iter()
            .filter(|layer| **layer == race)
            .count(),
        1,
        "{:?}",
        stack.layers()
    );
    let memory = stack
        .layer(&race)
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("created");
    assert_eq!(
        memory
            .scan(&Selector::new().the("ui/selected".parse()?))
            .len(),
        2
    );
    Ok(())
}

/// A commit refused for one of its writes writes none of them: a write
/// into the primary, one creating a session layer and one into a channel
/// beside a rule naming a layer of no scheme, or beside a write into a
/// durable layer the primary does not declare. No layer is created,
/// `session:` takes no instant, and the primary does not move.
async fn refused_commit_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let unknown: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": {
            "with": { "seen": { "the": "log/seen", "as": "Entity", "in": "mail:box" } }
        },
        "when": [{
            "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
            "where": { "this": { "?": { "name": "this" } }, "target": { "?": { "name": "seen" } } }
        }]
    }))?;
    let (fresh, other, mail): (Entity, Entity, Entity) = (
        "session:fresh".parse()?,
        "session:other".parse()?,
        "channel:mail".parse()?,
    );
    let doc: Entity = "doc:1".parse()?;
    let mut arrived = stack.arrivals_rows(&mail).expect("a channel");
    let own = own(&stack);
    let unchanged = |stack: &Stack, label: &str, head, layers: &[Entity], rows, sequence| {
        assert_eq!(branch.revision(), head, "{label}: the primary did not move");
        assert_eq!(stack.layers(), layers, "{label}: no layer created");
        assert!(stack.layer(&fresh).is_none(), "{label}");
        assert_eq!(own.export(), rows, "{label}: session: holds nothing new");
        assert_eq!(own.revision().sequence, sequence, "{label}: no instant");
    };

    let (head, layers) = (branch.revision(), stack.layers());
    let (rows, sequence) = (own.export(), own.revision().sequence);
    let refused = stack
        .transaction()
        .assert(the!("doc/title").of(doc.clone()).is("T".to_string()))
        .assert(flag(&doc).at(fresh.clone()))
        .assert(flag(&doc).at(mail.clone()))
        .assert(unknown.at(other.clone()))
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        matches!(refused, Err(CommitError::UnknownLayer { .. })),
        "{:?}",
        refused.err()
    );
    branch.refresh(operator).await?;
    unchanged(&stack, "unknown layer", head, &layers, rows, sequence);

    let (head, layers) = (branch.revision(), stack.layers());
    let (rows, sequence) = (own.export(), own.revision().sequence);
    let refused = stack
        .assert(the!("doc/title").of(doc.clone()).is("T".to_string()))
        .assert(flag(&doc).at(fresh.clone()))
        .assert(flag(&doc).at(mail.clone()))
        .assert(flag(&doc).at("memory:notes".parse::<Entity>()?))
        .perform(operator)
        .await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if layer == "memory:notes"),
        "{:?}",
        refused.err()
    );
    branch.refresh(operator).await?;
    unchanged(&stack, "undeclared durable", head, &layers, rows, sequence);
    assert!(
        committed(&branch, operator, "doc/title", &doc)
            .await?
            .is_empty()
    );
    assert!(arrived.rows().is_empty(), "the channel took nothing");
    Ok(())
}

/// A rule an earlier release stored in an earlier format naming a layer
/// it declared `mail:box`, in a concept premise, an attribute premise
/// under `when` or `unless`, or an equality, is left as it is by
/// [`Branch::migrate`](crate::Branch::migrate) and reported
/// with the layer it names. So is one naming both `control:` and
/// `mail:box`, its `control:` not renamed. The rest of the upgrade goes
/// on: a rule
/// beside it naming that release's loopback, `control:`, is renamed and
/// moves to the identity of the rule naming `channel:`, a rule beside
/// them in the same earlier format is rewritten, and both are
/// committed. A second run reports `mail:box` again and commits
/// nothing.
async fn upgrade_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let ping = |head: serde_json::Value, premise: serde_json::Value| -> Result<InductiveRule> {
        Ok(serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "seen": head } },
            "when": [{
                "assert": { "with": { "target": premise } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "target": { "?": { "name": "seen" } }
                }
            }]
        }))?)
    };
    let target = serde_json::json!({ "the": "cmd.ping/target", "as": "Entity" });
    let control = ping(
        serde_json::json!({ "the": "log/seen", "as": "Entity", "in": "control:" }),
        target.clone(),
    )?;
    // The same rule naming `channel:`, which the upgrade renames it to:
    // the layer is part of a rule's identity, so it is another rule.
    let channel = ping(
        serde_json::json!({ "the": "log/seen", "as": "Entity", "in": "channel:" }),
        target.clone(),
    )?;
    let mail = ping(
        serde_json::json!({ "the": "log/mailed", "as": "Entity" }),
        serde_json::json!({ "the": "cmd.ping/target", "as": "Entity", "in": "mail:box" }),
    )?;
    let plain = ping(
        serde_json::json!({ "the": "log/plain", "as": "Entity" }),
        target,
    )?;
    // The body the earlier release stored for each rule: its concept's
    // spelling, in format 3.
    let earlier = |rule: &InductiveRule| -> Result<Vec<u8>> {
        in_format_3(&Decoded::Inductive(rule.clone()))
    };
    // Rules naming `mail:box` in a premise's term, and one naming both
    // `control:` (its head) and `mail:box` (its premise).
    let mut unknown = layer_term_rules("mail:box")?;
    unknown.push(control_and_mail()?);
    let mut stored = Changes::new();
    let mut bodies = Vec::new();
    for rule in [&control, &mail, &plain].into_iter().chain(&unknown) {
        let body = earlier(rule)?;
        associate(
            &mut stored,
            source_attr(),
            &rule.this(),
            Value::Bytes(body.clone()),
        );
        bodies.push((rule.this(), body));
    }
    arrive(&branch, operator, stored).await?;
    branch.refresh(operator).await?;

    let upgraded = branch.migrate().perform(operator).await?.rules;
    branch.refresh(operator).await?;
    let mailbox: Entity = "mail:box".parse()?;
    let mut reported = upgraded.unknown_layers.clone();
    reported.sort();
    let mut expected: Vec<(Entity, Entity)> = [&mail]
        .into_iter()
        .chain(&unknown)
        .map(|rule| (rule.this(), mailbox.clone()))
        .collect();
    expected.sort();
    // The rule naming both is reported for `mail:box`, and is left as
    // it is, its `control:` not renamed.
    assert_eq!(reported, expected, "{upgraded:?}");
    assert_eq!(upgraded.renamed, vec![control.this()], "{upgraded:?}");
    assert_eq!(upgraded.rewritten, vec![plain.this()], "{upgraded:?}");
    assert_eq!(
        upgraded.reinstalled,
        vec![(control.this(), channel.this())],
        "renamed, the rule moves to its identity: {upgraded:?}"
    );
    assert!(upgraded.revision.is_some(), "the rest is committed");
    for (rule, body) in bodies.iter().skip(1) {
        if *rule == plain.this() {
            continue;
        }
        let held: Vec<Value> = committed(&branch, operator, "dialog.rule/source", rule)
            .await?
            .into_iter()
            .map(|fact| fact.is)
            .collect();
        assert_eq!(
            held,
            vec![Value::Bytes(body.clone())],
            "{rule}: left as it was stored"
        );
    }

    let again = branch.migrate().perform(operator).await?.rules;
    assert_eq!(
        again.unknown_layers.len(),
        1 + unknown.len(),
        "still reported: {again:?}"
    );
    assert!(again.renamed.is_empty(), "renamed once: {again:?}");
    assert_eq!(again.revision, None, "and nothing committed");
    Ok(())
}

/// A rule an earlier release's replica stored naming `control:` where
/// `layer` names its loopback, and the same rule naming `channel:`: an
/// inductive rule writing a pong into the loopback (`pong`), one reading
/// a ping from it (`seen`), one reading a ping from wherever a variable
/// its premise binds to the loopback names (`heard`), a deductive rule
/// reading a ping from it (`pinged`), one whose head names it
/// (`marked`), one reading a ping with an attribute premise from it
/// (`read`), one reading a ping from the layer an equality sets to it
/// (`equal`), one whose `unless` reads a ping from it (`unheard`), one
/// reading a ping from the layer a `coalesce` sets it equal to
/// (`coalesced`), and one reading a ping from the layer
/// `dialog/revision-slot` passes it through to (`slotted`).
fn loopback_rules(layer: &str) -> Result<Vec<Decoded>> {
    let entity = |the: &str, layer: Option<&str>| {
        let mut field = serde_json::json!({ "the": the, "as": "Entity" });
        if let Some(layer) = layer {
            field["in"] = serde_json::json!(layer);
        }
        field
    };
    let premise = |field: serde_json::Value, value: &str| {
        serde_json::json!({
            "assert": { "with": { "target": field } },
            "where": { "this": { "?": { "name": "this" } }, "target": { "?": { "name": value } } }
        })
    };
    let ping = |layer: Option<&str>| entity("cmd.ping/target", layer);
    let tab = Some("session:tab");
    let bound = serde_json::json!({
        "assert": {
            "with": {
                "target": { "the": "cmd.ping/target", "as": "Entity", "in": { "?": { "name": "at" } } }
            }
        },
        "where": {
            "this": { "?": { "name": "this" } },
            "target": { "?": { "name": "heard" } },
            "at": layer
        }
    });
    Ok(vec![
        Decoded::Inductive(serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "pong": entity("cmd.pong/target", Some(layer)) } },
            "when": [premise(ping(None), "pong")]
        }))?),
        Decoded::Inductive(serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "seen": entity("log/seen", tab) } },
            "when": [premise(ping(Some(layer)), "seen")]
        }))?),
        Decoded::Inductive(serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "heard": entity("log/heard", tab) } },
            "when": [bound]
        }))?),
        Decoded::Deductive(serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "pinged": entity("log/pinged", None) } },
            "when": [premise(ping(Some(layer)), "pinged")]
        }))?),
        // No definition says it, as it concludes into a channel.
        Decoded::Deductive(
            serde_json::from_value::<DeductiveRuleDescriptor>(serde_json::json!({
                "deduce": { "with": { "marked": entity("log/marked", Some(layer)) } },
                "when": [premise(ping(None), "marked")]
            }))?
            .compile_unstored()?,
        ),
        // A commit fires an inductive rule by a concept premise it
        // reads, not by an attribute premise, so these read the ping
        // from any layer to fire, and again from the loopback.
        Decoded::Inductive(serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "read": entity("log/read", tab) } },
            "when": [
                premise(ping(None), "pinged"),
                attribute_read("cmd.ping/target", "read", layer)
            ]
        }))?),
        Decoded::Inductive(serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "equal": entity("log/equal", tab) } },
            "when": [
                premise(ping(None), "pinged"),
                attribute_read("cmd.ping/target", "equal", serde_json::json!({ "?": { "name": "at" } })),
                { "assert": "==", "where": { "this": { "?": { "name": "at" } }, "is": layer } }
            ]
        }))?),
        Decoded::Inductive(serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "unheard": entity("log/unheard", tab) } },
            "when": [premise(ping(None), "unheard")],
            "unless": [attribute_read("cmd.ping/target", "", layer)]
        }))?),
        Decoded::Inductive(serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "coalesced": entity("log/coalesced", tab) } },
            "when": [
                premise(ping(None), "pinged"),
                attribute_read("cmd.ping/target", "coalesced", serde_json::json!({ "?": { "name": "at" } })),
                { "assert": "coalesce", "where": {
                    "source": { "?": { "name": "at" } }, "fallback": "memory:", "is": layer
                } }
            ]
        }))?),
        Decoded::Inductive(serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "slotted": entity("log/slotted", tab) } },
            "when": [
                premise(ping(None), "pinged"),
                attribute_read("cmd.ping/target", "slotted", serde_json::json!({ "?": { "name": "at" } })),
                { "assert": "dialog/revision-slot", "where": {
                    "of": { "entity:": layer }, "is": { "?": { "name": "at" } }
                } }
            ]
        }))?),
    ])
}

/// An attribute premise reading `the` of `?this` into `?is` (a blank for
/// an empty `is`) from the layer `layer` names, a constant or a variable.
fn attribute_read(the: &str, is: &str, layer: impl Into<serde_json::Value>) -> serde_json::Value {
    let value = match is {
        "" => serde_json::json!({ "?": {} }),
        name => serde_json::json!({ "?": { "name": name } }),
    };
    serde_json::json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": { "?": { "name": "this" } }, "is": value, "in": layer.into() }
    })
}

/// A rule of either kind, as the tests store it.
#[derive(Clone)]
#[allow(clippy::large_enum_variant)]
enum Decoded {
    Deductive(DeductiveRule),
    Inductive(InductiveRule),
}

impl Decoded {
    fn this(&self) -> Entity {
        match self {
            Decoded::Deductive(rule) => rule.this(),
            Decoded::Inductive(rule) => rule.this(),
        }
    }

    fn encode(&self) -> Vec<u8> {
        match self {
            Decoded::Deductive(rule) => rule.encode(),
            Decoded::Inductive(rule) => rule.encode(),
        }
    }

    /// What this release stores for it.
    fn stored(&self) -> Value {
        match self {
            Decoded::Deductive(rule) => rule.stored(),
            Decoded::Inductive(rule) => rule.stored(),
        }
    }
}

/// The body a release before format 4 stored for `rule`: its concept's
/// spelling, stamped with format 3.
fn in_format_3(rule: &Decoded) -> Result<Vec<u8>> {
    #[derive(serde::Serialize)]
    struct Envelope<T> {
        format: u64,
        rule: T,
    }
    Ok(match rule {
        Decoded::Deductive(rule) => serde_ipld_dagcbor::to_vec(&Envelope {
            format: 3,
            rule: rule.descriptor(),
        })?,
        Decoded::Inductive(rule) => serde_ipld_dagcbor::to_vec(&Envelope {
            format: 3,
            rule: rule
                .concept_descriptor()
                .ok_or_else(|| anyhow::anyhow!("a rule of one concept"))?,
        })?,
    })
}

/// What an earlier release stored for `rule` as it names `control:` wherever
/// `rule` names `channel:`: the entity of it, and its body in format 3 where
/// `format_3` and else in format 6. The two names are of one length, so the
/// one is the other in place.
fn in_control(rule: &Decoded, format_3: bool) -> Result<(Entity, Vec<u8>)> {
    let mut body = match format_3 {
        true => in_format_3(rule)?,
        false => rule.encode(),
    };
    let (channel, control) = (b"channel:", b"control:");
    let named = |at: &usize| body[*at..].starts_with(channel);
    for at in (0..body.len()).filter(named).collect::<Vec<_>>() {
        body[at..at + control.len()].copy_from_slice(control);
    }
    let entity = match rule {
        Decoded::Deductive(_) => DeductiveRule::read_unstored(&body).map(|rule| rule.this()),
        Decoded::Inductive(_) => InductiveRule::read_unstored(&body).map(|rule| rule.this()),
    };
    Ok((entity.context("a rule naming `control:`")?, body))
}

/// A rule naming `control:` that needs a relation derived, or is named as
/// an effect too, needs it still once
/// [`Branch::migrate`](crate::Branch::migrate) renames it
/// `channel:` (#1129): it moves to the identity of the rule naming
/// `channel:` and needing the same, whose body is all that identity
/// holds. The bodies arrive as a peer's do.
async fn needing_rename_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    // A rule needs what it reads.
    let reading = |mut rule: serde_json::Value| -> Result<serde_json::Value> {
        let when = rule["when"].as_array_mut().context("the premises")?;
        when.push(serde_json::json!({
            "assert": { "with": { "folded": { "the": "dialog.n.f.d/v", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "folded": { "?": {} } }
        }));
        Ok(rule)
    };
    let needing = || -> Result<Vec<Decoded>> {
        let needs = || vec!["dialog.n.f.d/v".to_string()];
        let label = Label {
            trigger: Some("cmd.ping/target".into()),
        };
        let mut rules = Vec::new();
        for rule in loopback_rules("channel:")?.into_iter().skip(1).take(3) {
            match rule {
                Decoded::Deductive(rule) => {
                    let rule = reading(serde_json::to_value(rule.descriptor())?)?;
                    let rule: DeductiveRule = serde_json::from_value(rule)?;
                    rules.push(Decoded::Deductive(rule.needing(needs())?));
                }
                Decoded::Inductive(rule) => {
                    let rule = reading(serde_json::to_value(rule.descriptor())?)?;
                    let rule: InductiveRule = serde_json::from_value(rule)?;
                    let rule = rule.needing(needs())?;
                    rules.push(Decoded::Inductive(rule.clone().labeled(label.clone())?));
                    rules.push(Decoded::Inductive(rule));
                }
            }
        }
        Ok(rules)
    };
    let channel = needing()?;
    let mut control = Vec::new();
    let mut stored = Changes::new();
    for rule in &channel {
        let (entity, body) = in_control(rule, false)?;
        associate(&mut stored, source_attr(), &entity, Value::Bytes(body));
        control.push(entity);
    }
    arrive(&branch, operator, stored).await?;
    branch.refresh(operator).await?;

    let upgraded = branch.migrate().perform(operator).await?.rules;
    branch.refresh(operator).await?;
    let mut moved: Vec<(Entity, Entity)> = control
        .iter()
        .zip(&channel)
        .map(|(old, new)| (old.clone(), new.this()))
        .collect();
    moved.sort();
    let mut reinstalled = upgraded.reinstalled.clone();
    reinstalled.sort();
    assert_eq!(reinstalled, moved, "{upgraded:?}");
    for new in &channel {
        let held: Vec<Value> = committed(&branch, operator, "dialog.rule/source", &new.this())
            .await?
            .into_iter()
            .map(|fact| fact.is)
            .collect();
        assert_eq!(held, vec![new.stored()]);
    }
    let again = branch.migrate().perform(operator).await?.rules;
    assert_eq!(again.revision, None, "{again:?}");
    Ok(())
}

/// Rules an earlier release's replica synced here naming its loopback,
/// `control:`, in a head, a premise, or a term a premise binds a layer
/// variable to, deductive and inductive, stored in format 3 or in the
/// current format, are renamed `channel:` by
/// [`Branch::migrate`](crate::Branch::migrate): the old body
/// is retracted, and the renamed rule, another rule since the layers a
/// rule names are part of its identity, is all its own entity holds. A
/// replica that already held the rule naming `channel:` ends with that
/// body alone under its entity and nothing under the old one. The renamed rules read and write the loopback:
/// a ping invoked through a stack fires each, and a transaction's query
/// derives from it. A second run commits nothing.
///
/// `marked`, a deduction concluding into `control:`, concludes into the
/// channel once renamed, which a deduction may not (a channel's facts last
/// one invocation), so no definition says it: it is left as it is and
/// reported under `dialog.rule/invalid` and `dialog.rule/error`
/// (`RulesUpgraded::undecodable`), and every other rule answers as before.
async fn control_rename_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for format_3 in [true, false] {
        let repo = test_repo(operator, peer).await;
        let branch = repo.branch("main").open().perform(operator).await?;
        let mut channel = loopback_rules("channel:")?;
        let mut control = Vec::new();
        let mut stored = Changes::new();
        for rule in &channel {
            let (entity, body) = in_control(rule, format_3)?;
            associate(&mut stored, source_attr(), &entity, Value::Bytes(body));
            control.push(entity);
        }
        let marked = control.remove(4);
        channel.remove(4);
        // The `seen` rule written again naming `channel:`, as its author
        // would, with its index facts, beside the old body. Its body alone is
        // what an uninstall leaves (see `unindexed_body_scenario`).
        match channel[1].clone() {
            Decoded::Deductive(rule) => rule.assert(&mut stored),
            Decoded::Inductive(rule) => rule.assert(&mut stored),
        }
        // What else an earlier release wrote naming `control:`: a channel
        // it declared `control:mail`, and a fact whose value is the
        // loopback, as a rule binding a ping's layer recorded it.
        let (mail, origin): (Entity, Entity) = ("control:mail".parse()?, "cmd:0".parse()?);
        let loopback = Value::Entity("control:".parse()?);
        let declared = Value::Entity("channel:".parse()?);
        associate(
            &mut stored,
            crate::layer_type_attr(),
            &mail,
            declared.clone(),
        );
        associate(
            &mut stored,
            "log/origin".parse()?,
            &origin,
            loopback.clone(),
        );
        arrive(&branch, operator, stored).await?;
        // What reads the pong a renamed rule writes into the loopback.
        let ponged: InductiveRule = serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "ponged": { "the": "log/ponged", "as": "Entity", "in": "session:tab" } } },
            "when": [{
                "assert": { "with": { "target": { "the": "cmd.pong/target", "as": "Entity", "in": "channel:" } } },
                "where": { "this": { "?": { "name": "this" } }, "target": { "?": { "name": "ponged" } } }
            }]
        }))?;
        branch
            .transaction()
            .assert(ponged)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        branch.refresh(operator).await?;

        let upgraded = branch.migrate().perform(operator).await?.rules;
        branch.refresh(operator).await?;
        let mut identities = control.clone();
        identities.sort();
        let mut renamed = upgraded.renamed.clone();
        renamed.sort();
        assert_eq!(renamed, identities, "format 3 {format_3}: {upgraded:?}");
        // The layers a rule names are part of its identity, wherever it
        // names them: renamed, each is another rule, re-installed under
        // its identity, `seen` too, whose identity already holds the body
        // its author wrote again.
        let mut moved: Vec<(Entity, Entity)> = control
            .iter()
            .zip(&channel)
            .map(|(old, new)| (old.clone(), new.this()))
            .collect();
        for (old, new) in &moved {
            assert_ne!(old, new, "format 3 {format_3}: a new identity");
        }
        moved.sort();
        let mut reinstalled = upgraded.reinstalled.clone();
        reinstalled.sort();
        assert_eq!(reinstalled, moved, "format 3 {format_3}: {upgraded:?}");
        assert!(
            upgraded.rewritten.is_empty(),
            "format 3 {format_3}: {upgraded:?}"
        );
        assert!(upgraded.unknown_layers.is_empty(), "{upgraded:?}");
        assert!(
            upgraded.revision.is_some(),
            "format 3 {format_3}: committed"
        );
        let sources = |entity: Entity| {
            let branch = &branch;
            async move {
                Ok::<_, anyhow::Error>(
                    committed(branch, operator, "dialog.rule/source", &entity)
                        .await?
                        .into_iter()
                        .map(|fact| fact.is)
                        .collect::<Vec<Value>>(),
                )
            }
        };
        for (old, new) in control.iter().zip(&channel) {
            assert!(
                sources(old.clone()).await?.is_empty(),
                "format 3 {format_3}: the old body of {old} is retracted"
            );
            assert_eq!(
                sources(new.this()).await?,
                vec![new.stored()],
                "format 3 {format_3}: {} holds the renamed body alone",
                new.this()
            );
        }

        // `marked`, a deduction into `control:`, concludes into the
        // channel once renamed, which no deduction may, so no definition
        // says it: it is left as it is, reported where a query reads it,
        // and every other rule answers as before (below).
        assert!(upgraded.set_aside.is_empty(), "{upgraded:?}");
        assert_eq!(
            upgraded.undecodable,
            vec![marked.clone()],
            "format 3 {format_3}: {upgraded:?}"
        );
        let why = match format_3 {
            true => "it concludes a fact in a channel",
            false => "control: is no layer",
        };
        for attribute in ["dialog.rule/invalid", "dialog.rule/error"] {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("text".into(), Term::var("text"));
            let reported: Vec<(Entity, Value)> = branch
                .query()
                .select(ConceptQuery {
                    predicate: serde_json::from_value(serde_json::json!({ "with": {
                        "text": { "the": attribute, "as": "text:" }
                    }}))?,
                    terms,
                })
                .perform(operator)
                .try_vec()
                .await?
                .iter()
                .filter_map(|row| {
                    Some((row.entity().clone(), row.source().value_of("text")?.clone()))
                })
                .collect();
            // Neither the name nor the channel it is now called says a
            // deduction, and which of the two is said depends on the format.
            assert!(
                matches!(reported.as_slice(), [(rule, Value::String(reason))]
                    if *rule == marked && reason.contains(why)),
                "format 3 {format_3}: {attribute} reports the set-aside rule alone: {reported:?}"
            );
        }

        let again = branch.migrate().perform(operator).await?.rules;
        assert_eq!(again.revision, None, "format 3 {format_3}: {again:?}");
        assert!(again.renamed.is_empty(), "format 3 {format_3}: {again:?}");
        // The upgrade renames rules alone.
        for (the, of, is) in [
            ("dialog.layer/type", &mail, declared.clone()),
            ("log/origin", &origin, loopback.clone()),
        ] {
            let values: Vec<Value> = committed(&branch, operator, the, of)
                .await?
                .into_iter()
                .map(|fact| fact.is)
                .collect();
            assert_eq!(values, vec![is], "format 3 {format_3}: {the} of {of}");
        }

        let stack = branch.stack().perform(operator).await?;
        let (command, target): (Entity, Entity) = ("cmd:1".parse()?, "doc:t".parse()?);
        let Decoded::Deductive(reader) = &channel[3] else {
            unreachable!("pinged is deductive");
        };
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("pinged".into(), Term::var("pinged"));
        let pinged: Vec<ConceptConclusion> = stack
            .transaction()
            .dispatch(
                the!("cmd.ping/target")
                    .of(command.clone())
                    .is(target.clone()),
            )
            .query()
            .select(ConceptQuery {
                predicate: reader.conclusion().clone(),
                terms,
            })
            .perform(operator)
            .try_vec()
            .await?;
        assert_eq!(
            pinged
                .iter()
                .map(|row| row.entity().clone())
                .collect::<Vec<_>>(),
            vec![command.clone()],
            "format 3 {format_3}: the deductive rule reads the ping from channel:"
        );
        stack
            .invoke(
                the!("cmd.ping/target")
                    .of(command.clone())
                    .is(target.clone()),
            )
            .perform(operator)
            .await?;
        let tab = stack
            .layer(&"session:tab".parse()?)
            .and_then(|layer| layer.ephemeral().cloned())
            .expect("the rules wrote into session:tab");
        for the in [
            "log/seen",
            "log/heard",
            "log/ponged",
            "log/read",
            "log/equal",
            "log/coalesced",
            "log/slotted",
        ] {
            assert_eq!(
                held(&tab, the, &command)?,
                vec![Value::Entity(target.clone())],
                "format 3 {format_3}: {the}"
            );
        }
        // The ping is in the loopback, which `unheard`'s `unless` reads
        // now: it does not fire, as it did reading `control:`, which held
        // nothing.
        assert!(
            held(&tab, "log/unheard", &command)?.is_empty(),
            "format 3 {format_3}: unheard"
        );
    }
    Ok(())
}

/// A rule reading `?at`, the layer a ping is in, whose `compare`
/// premises order it, and whose head writes into `head_in`, or into the
/// primary for `None`.
fn bounded(head_in: Option<&str>, compare: &[serde_json::Value]) -> Result<InductiveRule> {
    let mut head = serde_json::json!({ "the": "log/bounded", "as": "Entity" });
    if let Some(layer) = head_in {
        head["in"] = serde_json::json!(layer);
    }
    let mut when = vec![attribute_read(
        "cmd.ping/target",
        "bounded",
        serde_json::json!({ "?": { "name": "at" } }),
    )];
    when.extend(compare.iter().cloned());
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "bounded": head } },
        "when": when
    }))?)
}

/// A premise `comparison` of `of` and `with`.
fn compare(comparison: &str, of: serde_json::Value, with: serde_json::Value) -> serde_json::Value {
    serde_json::json!({ "assert": comparison, "where": { "of": of, "with": with } })
}

/// The entity `name` as a rule's constant.
fn named(name: &str) -> serde_json::Value {
    serde_json::json!({ "entity:": name })
}

/// The variable `name` as a rule's term.
fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

/// A bound an ordering comparison orders a layer variable against is
/// not a layer: a rule naming one under no scheme, or `control:`, there
/// is installed. [`Branch::migrate`] reports a stored rule in
/// `ordered_layers` exactly when one of its comparisons holds of the
/// loopback, or of a `control:<name>` it names, under one of its names
/// and not the other, with the bound, both names and which way it held,
/// every time it runs: `?at >= control:` held and does not, `?at <
/// control:` did not and does, `control: > ?at` (the layer on the other
/// side) did not and does, `?at >= cm:` (a bound between `channel:` and
/// `control:`) held and does not, `?at >= control:mail` beside a head in
/// `control:` held of `control:mail` and does not of `channel:mail`, and
/// `?at >= ?b` with `?b == control:` held and does not. `?at <=
/// control:`, through a variable or not, and `?at >= mail:box` hold or
/// fail under both names and are not reported, nor is a comparison of a
/// value read (`?bounded >= control:`), which orders no layer.
/// `?at <= channel:`, as a rule written on this release would order it,
/// did not hold of `control:` and does of `channel:`, and is reported on
/// every run: the upgrade cannot tell it from a rule an earlier release
/// wrote. No bound is renamed; the head in `control:` is.
async fn ordered_layer_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    for bound in ["mail:box", "control:"] {
        let rule = bounded(None, &[compare(">=", var("at"), named(bound))])?;
        branch
            .transaction()
            .assert(rule.clone())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        branch.refresh(operator).await?;
        assert_eq!(
            committed(&branch, operator, "dialog.rule/source", &rule.this())
                .await?
                .len(),
            1,
            "{bound}: installed"
        );
    }

    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let through = |comparison: &str| {
        bounded(
            None,
            &[
                serde_json::json!({ "assert": "==", "where": { "this": var("b"), "is": named("control:") } }),
                compare(comparison, var("at"), var("b")),
            ],
        )
    };
    let at_least = bounded(None, &[compare(">=", var("at"), named("control:"))])?;
    let below = bounded(None, &[compare("<", var("at"), named("control:"))])?;
    let other_side = bounded(None, &[compare(">", named("control:"), var("at"))])?;
    let between = bounded(None, &[compare(">=", var("at"), named("cm:"))])?;
    let headed = bounded(
        Some("control:"),
        &[compare(">=", var("at"), named("control:mail"))],
    )?;
    let through_at_least = through(">=")?;
    let at_most = bounded(None, &[compare("<=", var("at"), named("control:"))])?;
    let through_at_most = through("<=")?;
    let unrelated = bounded(None, &[compare(">=", var("at"), named("mail:box"))])?;
    let value = bounded(None, &[compare(">=", var("bounded"), named("control:"))])?;
    let current = bounded(None, &[compare("<=", var("at"), named("channel:"))])?;
    let rules = [
        &at_least,
        &below,
        &other_side,
        &between,
        &headed,
        &through_at_least,
        &at_most,
        &through_at_most,
        &unrelated,
        &value,
        &current,
    ];
    let mut stored = Changes::new();
    for rule in rules {
        associate(&mut stored, source_attr(), &rule.this(), rule.stored());
    }
    arrive(&branch, operator, stored).await?;
    branch.refresh(operator).await?;

    let loopback = |bound: &str, held: bool| -> Result<OrderedLayer> {
        Ok(OrderedLayer {
            bound: Value::Entity(bound.parse()?),
            was: "control:".parse()?,
            is: "channel:".parse()?,
            held,
        })
    };
    let mail = OrderedLayer {
        bound: Value::Entity("control:mail".parse()?),
        was: "control:mail".parse()?,
        is: "channel:mail".parse()?,
        held: true,
    };
    // The head is renamed, the bound left as it is, and the renamed rule
    // is another rule, under its own identity.
    let renamed = bounded(
        Some("channel:"),
        &[compare(">=", var("at"), named("control:mail"))],
    )?;
    let expected = |headed: &InductiveRule| -> Result<Vec<(Entity, Vec<OrderedLayer>)>> {
        let mut expected = vec![
            (at_least.this(), vec![loopback("control:", true)?]),
            (below.this(), vec![loopback("control:", false)?]),
            (other_side.this(), vec![loopback("control:", false)?]),
            (between.this(), vec![loopback("cm:", true)?]),
            (headed.this(), vec![mail.clone()]),
            (through_at_least.this(), vec![loopback("control:", true)?]),
            (current.this(), vec![loopback("channel:", false)?]),
        ];
        expected.sort_by(|(a, _), (b, _)| a.cmp(b));
        // A bound by a variable that equals it is the bound itself: one rule.
        expected.dedup();
        Ok(expected)
    };

    let upgraded = branch.migrate().perform(operator).await?.rules;
    branch.refresh(operator).await?;
    let mut reported = upgraded.ordered_layers.clone();
    reported.sort_by(|(a, _), (b, _)| a.cmp(b));
    assert_eq!(reported, expected(&headed)?, "{upgraded:?}");
    assert_eq!(upgraded.renamed, vec![headed.this()], "{upgraded:?}");
    assert!(upgraded.unknown_layers.is_empty(), "{upgraded:?}");
    let mut sources: Vec<(Entity, Option<Value>)> = rules
        .iter()
        .filter(|rule| rule.this() != headed.this())
        .map(|rule| (rule.this(), Some(rule.stored())))
        .collect();
    sources.push((headed.this(), None));
    sources.push((renamed.this(), Some(renamed.stored())));
    for (rule, body) in sources {
        let held: Vec<Value> = committed(&branch, operator, "dialog.rule/source", &rule)
            .await?
            .into_iter()
            .map(|fact| fact.is)
            .collect();
        assert_eq!(
            held,
            body.into_iter().collect::<Vec<_>>(),
            "{rule}: no bound renamed"
        );
    }

    // Reported again, the renamed rule under its own identity.
    let again = branch.migrate().perform(operator).await?.rules;
    let mut reported = again.ordered_layers.clone();
    reported.sort_by(|(a, _), (b, _)| a.cmp(b));
    assert_eq!(reported, expected(&renamed)?, "still reported: {again:?}");
    assert_eq!(again.revision, None, "and nothing committed: {again:?}");
    Ok(())
}

/// An inductive rule over `cmd.ping/target` whose head writes
/// `log/seen` into `head_in`, or into the primary for `None`.
fn ping(head_in: Option<&str>) -> Result<InductiveRule> {
    let mut head = serde_json::json!({ "the": "log/seen", "as": "Entity" });
    if let Some(layer) = head_in {
        head["in"] = serde_json::json!(layer);
    }
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": head } },
        "when": [{
            "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "target": { "?": { "name": "seen" } }
            }
        }]
    }))?)
}

/// A ping of `doc:t` and a title beside it, committed through `branch`.
async fn ping_through<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> result::Result<Revision, CommitError> {
    let (command, target): (Entity, Entity) = (
        "cmd:1".parse().expect("an entity"),
        "doc:t".parse().expect("an entity"),
    );
    branch
        .transaction()
        .assert(the!("cmd.ping/target").of(command).is(target.clone()))
        .assert(the!("doc/title").of(target).is("T".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await
}

/// How a rule reaches a branch in [`no_stack_rule_head_scenario`]:
/// written by this replica, or arrived already written, as a peer's
/// rule does.
#[derive(Debug, Clone, Copy)]
enum Planted {
    Local,
    Peer,
}

/// Put `rule` on `branch` as `planted` says.
async fn plant<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: InductiveRule,
    planted: Planted,
) -> Result<()> {
    match planted {
        Planted::Local => {
            branch
                .transaction()
                .assert(rule)
                .commit()
                .publish()
                .perform(operator)
                .await?;
        }
        Planted::Peer => {
            let mut changes = Changes::new();
            rule.assert(&mut changes);
            arrive(branch, operator, changes).await?;
        }
    }
    branch.refresh(operator).await?;
    Ok(())
}

/// The reasons `branch`'s `session:`, its overlay, gives under
/// `dialog.rule/set-aside` of `rule`, read by a query of the branch,
/// sorted.
async fn set_aside_on<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<String>> {
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(set_aside_attr()))
            .of(Term::from(rule.clone()))
            .is(Term::<String>::var("why")),
    )
    .with_layer(Term::from(session_layer()));
    let claims: Vec<dialog_query::Claim> = branch
        .query()
        .select(query)
        .perform(operator)
        .try_vec()
        .await?;
    let mut reasons: Vec<String> = claims
        .iter()
        .map(|claim| match &claim.is {
            Value::String(reason) => reason.clone(),
            other => format!("{other:?}"),
        })
        .collect();
    reasons.sort();
    Ok(reasons)
}

/// A rule firing through a branch with no stack never fails the commit
/// that fires it (L0, "A layer on a bare branch"). A branch alone holds
/// the primary, its overlay as `session:`, and the loopback `channel:`,
/// and nothing else: a head writing into `channel:<name>`,
/// `session:<name>` or an undeclared `memory:<name>` has its firing set
/// aside, whether the rule is this replica's or arrived from a peer. The
/// commit lands with what it staged, the set-aside head is written
/// nowhere, and the branch's `session:` says which rule and why under
/// `dialog.rule/set-aside`, read by a query of the branch. A head
/// writing into the loopback or into `session:` lands. (A write the
/// commit stages itself into such a layer is still refused,
/// [`no_stack_scenario`].)
async fn no_stack_rule_head_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (command, target): (Entity, Entity) = ("cmd:1".parse()?, "doc:t".parse()?);
    for planted in [Planted::Local, Planted::Peer] {
        for name in ["channel:x", "session:x", "memory:x"] {
            let repo = test_repo(operator, peer).await;
            let branch = repo.branch("main").open().perform(operator).await?;
            let unrelated: Entity = "doc:0".parse()?;
            branch
                .transaction()
                .assert(the!("doc/title").of(unrelated.clone()).is("U".to_string()))
                .commit()
                .publish()
                .perform(operator)
                .await?;
            branch.refresh(operator).await?;
            let rule = ping(Some(name))?;
            let id = rule.this();
            plant(&branch, operator, rule, planted).await?;
            let landed = ping_through(&branch, operator).await;
            assert!(landed.is_ok(), "{planted:?} {name}: {:?}", landed.err());
            branch.refresh(operator).await?;
            assert_eq!(
                committed(&branch, operator, "doc/title", &target)
                    .await?
                    .len(),
                1,
                "{planted:?} {name}: the commit lands with what it staged"
            );
            assert!(
                committed(&branch, operator, "log/seen", &command)
                    .await?
                    .is_empty(),
                "{planted:?} {name}: the head is not redirected into the primary"
            );
            assert!(
                held(branch.overlay(), "log/seen", &command)?.is_empty(),
                "{planted:?} {name}: nor into the overlay"
            );
            let reasons = set_aside_on(&branch, operator, &id).await?;
            assert_eq!(reasons.len(), 1, "{planted:?} {name}: {reasons:?}");
            assert!(
                reasons[0].contains(name) && reasons[0].contains("log/seen"),
                "{planted:?} {name}: {reasons:?}"
            );
            assert_eq!(
                committed(&branch, operator, "doc/title", &unrelated)
                    .await?
                    .len(),
                1,
                "{planted:?} {name}: an unrelated read answers as before"
            );
        }
    }
    for name in ["channel:", "session:"] {
        let repo = test_repo(operator, peer).await;
        let branch = repo.branch("main").open().perform(operator).await?;
        let rule = ping(Some(name))?;
        let id = rule.this();
        plant(&branch, operator, rule, Planted::Peer).await?;
        ping_through(&branch, operator).await?;
        branch.refresh(operator).await?;
        assert_eq!(
            committed(&branch, operator, "doc/title", &target)
                .await?
                .len(),
            1,
            "{name}: the commit lands"
        );
        assert!(
            set_aside_on(&branch, operator, &id).await?.is_empty(),
            "{name}: nothing is set aside"
        );
        if name == "session:" {
            assert_eq!(
                held(branch.overlay(), "log/seen", &command)?,
                vec![Value::Entity(target.clone())],
                "{name}: the head lands in the overlay"
            );
        }
    }
    Ok(())
}

/// The facts of `the` on `of` committed to `snapshot`'s tree.
async fn committed_in<S: PeerSpace>(
    snapshot: &crate::Snapshot,
    env: &Peer<S, Session>,
    the: &str,
    of: &Entity,
) -> Result<Vec<Fact>> {
    let selector: Selector<Constrained> = Selector::new()
        .of(of.clone())
        .the(the.parse::<dialog_corpus::Relation>()?);
    Ok(snapshot
        .claims()
        .select(selector)
        .to_owned()
        .perform(env)
        .await?
        .try_collect()
        .await?)
}

/// A ping of `doc:t` and a title beside it, committed through `snapshot`.
async fn ping_through_snapshot<S: PeerSpace>(
    snapshot: &crate::Snapshot,
    operator: &Peer<S, Session>,
) -> result::Result<Revision, CommitError> {
    let (command, target): (Entity, Entity) = (
        "cmd:1".parse().expect("an entity"),
        "doc:t".parse().expect("an entity"),
    );
    snapshot
        .transaction()
        .assert(the!("cmd.ping/target").of(command).is(target.clone()))
        .assert(the!("doc/title").of(target).is("T".to_string()))
        .commit()
        .perform(operator)
        .await
}

/// L0: a snapshot commit holds the layers a bare branch does, the
/// primary, its overlay as `session:` and the loopback, and what it
/// accepts lands. A write it stages into `session:` lands in the
/// snapshot's overlay, read back by [`Snapshot::query`](crate::Snapshot::query),
/// and never in its tree or the branch's overlay; a rule head into
/// `session:` lands there too, whether the rule is this replica's or a
/// peer's. A write it stages into `session:<name>`, `channel:<name>` or
/// an undeclared `memory:<name>` is refused with
/// [`CommitError::UnboundLayer`], nothing written: the snapshot does not
/// move, its overlay is as it was, and the write beside it is not
/// committed. A rule head into one of them is set aside and reported in
/// the snapshot's `session:`, the commit landing with what it staged.
async fn snapshot_session_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let unrelated: Entity = "doc:0".parse()?;
    branch
        .transaction()
        .assert(the!("doc/title").of(unrelated.clone()).is("U".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let snapshot = branch.snapshot().expect("a first commit");
    let doc: Entity = "doc:1".parse()?;

    // A staged write into `session:` lands in the snapshot's overlay.
    snapshot
        .transaction()
        .assert(the!("doc/title").of(doc.clone()).is("T".to_string()))
        .assert(flag(&doc).at(session_layer()))
        .commit()
        .perform(operator)
        .await?;
    let read: Vec<dialog_query::Claim> = snapshot
        .query()
        .select(flags_in(Term::from(session_layer())))
        .perform(operator)
        .try_vec()
        .await?;
    assert_eq!(
        read.iter()
            .map(|claim| claim.of.clone())
            .collect::<Vec<_>>(),
        vec![doc.clone()],
        "read back through the snapshot's query"
    );
    assert_eq!(
        held(snapshot.overlay(), "ui/selected", &doc)?,
        vec![true.into()]
    );
    assert!(
        committed_in(&snapshot, operator, "ui/selected", &doc)
            .await?
            .is_empty(),
        "not in the snapshot's tree"
    );
    assert_eq!(
        committed_in(&snapshot, operator, "doc/title", &doc)
            .await?
            .len(),
        1,
        "the write beside it is committed"
    );
    assert!(branch.overlay().is_empty(), "nor in the branch's overlay");

    // A retraction it stages of a fact the overlay holds retracts it
    // there, as on a bare branch.
    snapshot
        .transaction()
        .retract(flag(&doc))
        .commit()
        .perform(operator)
        .await?;
    assert!(
        held(snapshot.overlay(), "ui/selected", &doc)?.is_empty(),
        "the retraction lands in the overlay"
    );
    snapshot
        .transaction()
        .assert(flag(&doc).at(session_layer()))
        .commit()
        .perform(operator)
        .await?;

    // A staged write into any other layer is refused, nothing written.
    let other: Entity = "doc:2".parse()?;
    for name in ["channel:x", "session:x", "memory:x"] {
        let head = snapshot.revision();
        let refused = snapshot
            .transaction()
            .assert(the!("doc/title").of(other.clone()).is("T".to_string()))
            .assert(flag(&other).at(name.parse::<Entity>()?))
            .commit()
            .perform(operator)
            .await;
        assert!(
            matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if layer == name),
            "{name}: {:?}",
            refused.err()
        );
        assert_eq!(
            snapshot.revision(),
            head,
            "{name}: the snapshot did not move"
        );
        assert!(
            held(snapshot.overlay(), "ui/selected", &other)?.is_empty(),
            "{name}: nor its overlay"
        );
        assert!(
            committed_in(&snapshot, operator, "doc/title", &other)
                .await?
                .is_empty(),
            "{name}: the write beside it is not committed"
        );
    }

    // A rule head into `session:` lands in the overlay; one into a layer
    // the snapshot lacks is set aside and reported there.
    let (command, target): (Entity, Entity) = ("cmd:1".parse()?, "doc:t".parse()?);
    for planted in [Planted::Local, Planted::Peer] {
        for name in ["session:", "session:x"] {
            let repo = test_repo(operator, peer).await;
            let branch = repo.branch("main").open().perform(operator).await?;
            branch
                .transaction()
                .assert(the!("doc/title").of(unrelated.clone()).is("U".to_string()))
                .commit()
                .publish()
                .perform(operator)
                .await?;
            branch.refresh(operator).await?;
            let rule = ping(Some(name))?;
            let id = rule.this();
            plant(&branch, operator, rule, planted).await?;
            let snapshot = branch.snapshot().expect("a commit");
            let landed = ping_through_snapshot(&snapshot, operator).await;
            assert!(landed.is_ok(), "{planted:?} {name}: {:?}", landed.err());
            assert_eq!(
                committed_in(&snapshot, operator, "doc/title", &target)
                    .await?
                    .len(),
                1,
                "{planted:?} {name}: the commit lands with what it staged"
            );
            assert!(
                committed_in(&snapshot, operator, "log/seen", &command)
                    .await?
                    .is_empty(),
                "{planted:?} {name}: the head is not in the tree"
            );
            let reasons = reasons_of(
                &snapshot
                    .query()
                    .select(set_aside_query(&id))
                    .perform(operator)
                    .try_vec()
                    .await?,
            );
            if name == "session:" {
                assert_eq!(
                    held(snapshot.overlay(), "log/seen", &command)?,
                    vec![Value::Entity(target.clone())],
                    "{planted:?} {name}: the head lands in the overlay"
                );
                assert!(reasons.is_empty(), "{planted:?} {name}: {reasons:?}");
            } else {
                assert!(
                    held(snapshot.overlay(), "log/seen", &command)?.is_empty(),
                    "{planted:?} {name}: the head lands nowhere"
                );
                assert_eq!(reasons.len(), 1, "{planted:?} {name}: {reasons:?}");
                assert!(
                    reasons[0].contains(name) && reasons[0].contains("log/seen"),
                    "{planted:?} {name}: {reasons:?}"
                );
            }
            assert!(
                branch.overlay().is_empty(),
                "{planted:?} {name}: the branch's overlay is untouched"
            );
            assert_eq!(
                committed_in(&snapshot, operator, "doc/title", &unrelated)
                    .await?
                    .len(),
                1,
                "{planted:?} {name}: an unrelated read answers as before"
            );
        }
    }
    Ok(())
}

/// An inductive rule over `cmd.ping/target` whose head writes `log/seen`
/// into the layer the command's `cmd.ping/at` names.
fn ping_at_rule() -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": {
            "the": "log/seen", "as": "Entity", "in": { "?": { "name": "at" } }
        } } },
        "when": [{
            "assert": {
                "with": {
                    "target": { "the": "cmd.ping/target", "as": "Entity" },
                    "at": { "the": "cmd.ping/at", "as": "Entity" }
                }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "target": { "?": { "name": "seen" } },
                "at": { "?": { "name": "at" } }
            }
        }]
    }))?)
}

/// Where [`set_aside_report_scenario`] commits: through a branch with no
/// stack, through a stack, or through a snapshot of the branch.
#[derive(Debug, Clone, Copy)]
enum Through {
    Branch,
    Stack,
    Snapshot,
}

/// `dialog.rule/set-aside` of `rule`, read in `session:`.
fn set_aside_query(rule: &Entity) -> AttributeQuery {
    AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(set_aside_attr()))
            .of(Term::from(rule.clone()))
            .is(Term::<String>::var("why")),
    )
    .with_layer(Term::from(session_layer()))
}

/// The reasons `claims` give, sorted.
fn reasons_of(claims: &[dialog_query::Claim]) -> Vec<String> {
    let mut reasons: Vec<String> = claims
        .iter()
        .map(|claim| match &claim.is {
            Value::String(reason) => reason.clone(),
            other => format!("{other:?}"),
        })
        .collect();
    reasons.sort();
    reasons
}

/// What [`set_aside_report_scenario`] commits through.
struct On<'a> {
    through: Through,
    branch: &'a Branch,
    stack: Option<&'a Stack>,
    snapshot: Option<&'a crate::Snapshot>,
}

impl On<'_> {
    /// Commit a ping of `doc:<n>` by `cmd:<n>`, its head bound into `at`.
    async fn ping<S: PeerSpace>(
        &self,
        operator: &Peer<S, Session>,
        n: u32,
        at: &str,
    ) -> Result<()> {
        let command: Entity = format!("cmd:{n}").parse()?;
        let target = the!("cmd.ping/target")
            .of(command.clone())
            .is(format!("doc:{n}").parse::<Entity>()?);
        let at = the!("cmd.ping/at").of(command).is(at.parse::<Entity>()?);
        match self.through {
            Through::Branch => {
                self.branch
                    .transaction()
                    .assert(target)
                    .assert(at)
                    .commit()
                    .publish()
                    .perform(operator)
                    .await?;
                self.branch.refresh(operator).await?;
            }
            Through::Stack => {
                self.stack
                    .expect("a stack")
                    .assert(target)
                    .assert(at)
                    .perform(operator)
                    .await?;
            }
            Through::Snapshot => {
                self.snapshot
                    .expect("a snapshot")
                    .transaction()
                    .assert(target)
                    .assert(at)
                    .commit()
                    .perform(operator)
                    .await?;
            }
        }
        Ok(())
    }

    /// The reasons a query of what is committed through gives under
    /// `dialog.rule/set-aside` of `rule` in `session:`, sorted.
    async fn reported<S: PeerSpace>(
        &self,
        operator: &Peer<S, Session>,
        rule: &Entity,
    ) -> Result<Vec<String>> {
        let query = set_aside_query(rule);
        let claims: Vec<dialog_query::Claim> = match self.through {
            Through::Branch => {
                self.branch
                    .query()
                    .select(query)
                    .perform(operator)
                    .try_vec()
                    .await?
            }
            Through::Stack => {
                self.stack
                    .expect("a stack")
                    .query()
                    .select(query)
                    .perform(operator)
                    .try_vec()
                    .await?
            }
            Through::Snapshot => {
                self.snapshot
                    .expect("a snapshot")
                    .query()
                    .select(query)
                    .perform(operator)
                    .try_vec()
                    .await?
            }
        };
        Ok(reasons_of(&claims))
    }
}

/// L0 and the calls table, where a set-aside is read (L-f): whatever a
/// commit sets aside is readable by a query of what the commit went
/// through, right after it lands: a branch with no stack in its overlay,
/// a stack in its own layer, a snapshot in its own overlay, each read as
/// `session:`. A rule keeps one report per reason: the same bad rule
/// firing over many commits leaves one row, not one a commit, and a
/// commit that sets the rule aside again replaces what the last one
/// said. A later commit in which the rule fires and lands leaves the
/// report as it was. The commits land with what they staged, and an
/// unrelated read answers as before.
async fn set_aside_report_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for through in [Through::Branch, Through::Stack, Through::Snapshot] {
        let repo = test_repo(operator, peer).await;
        let branch = repo.branch("main").open().perform(operator).await?;
        let unrelated: Entity = "doc:0".parse()?;
        branch
            .transaction()
            .assert(the!("doc/title").of(unrelated.clone()).is("U".to_string()))
            .commit()
            .publish()
            .perform(operator)
            .await?;
        let rule = ping_at_rule()?;
        let id = rule.this();
        let mut planted = Changes::new();
        rule.assert(&mut planted);
        arrive(&branch, operator, planted).await?;
        branch.refresh(operator).await?;
        let stack = match through {
            Through::Stack => Some(branch.stack().perform(operator).await?),
            _ => None,
        };
        let snapshot = match through {
            Through::Snapshot => Some(branch.snapshot().expect("a snapshot")),
            _ => None,
        };
        let on = On {
            through,
            branch: &branch,
            stack: stack.as_ref(),
            snapshot: snapshot.as_ref(),
        };
        for n in 1..=5 {
            on.ping(operator, n, "memory:a").await?;
        }
        let said = on.reported(operator, &id).await?;
        assert_eq!(
            said.len(),
            1,
            "{through:?}: one report, not one a commit: {said:?}"
        );
        assert!(said[0].contains("memory:a"), "{through:?}: {said:?}");

        on.ping(operator, 6, "memory:b").await?;
        let said = on.reported(operator, &id).await?;
        assert_eq!(
            said.len(),
            1,
            "{through:?}: replaced, not appended: {said:?}"
        );
        assert!(said[0].contains("memory:b"), "{through:?}: {said:?}");

        on.ping(operator, 7, "memory:").await?;
        assert_eq!(
            on.reported(operator, &id).await?,
            said,
            "{through:?}: a later commit the rule lands in leaves the report"
        );
        assert_eq!(
            committed(&branch, operator, "doc/title", &unrelated)
                .await?
                .len(),
            1,
            "{through:?}: an unrelated read answers as before"
        );
    }
    Ok(())
}

/// What a ping of `doc:t` through `stack` wrote into `session:tab`.
async fn pinged_into_tab<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    command: &str,
) -> Result<Vec<Value>> {
    stack
        .assert(
            the!("cmd.ping/target")
                .of(command.parse::<Entity>()?)
                .is("doc:t".parse::<Entity>()?),
        )
        .perform(operator)
        .await?;
    match stack
        .layer(&"session:tab".parse()?)
        .and_then(|layer| layer.ephemeral().cloned())
    {
        Some(tab) => held(&tab, "log/seen", &command.parse()?),
        None => Ok(Vec::new()),
    }
}

/// The `control:` body an earlier release's replica stored and synced
/// here, under the entity that release gave it: the one of the rule
/// writing into no layer, since that release left the layer out of a
/// rule's identity (#974).
async fn synced_control_rule<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<(InductiveRule, Entity)> {
    let control = ping(Some("control:"))?;
    let earlier = ping(None)?.this();
    let mut stored = Changes::new();
    let body = Value::Bytes(control.encode());
    associate(&mut stored, source_attr(), &earlier, body);
    arrive(branch, operator, stored).await?;
    branch.refresh(operator).await?;
    Ok((control, earlier))
}

/// The layers a rule names are part of its identity, so the rule an
/// author writes again into `session:tab`, in place of one an earlier
/// release synced naming `control:`, is another rule, under an entity
/// of its own, and fires beside the old body, which is inert where it
/// stands. [`Branch::migrate`](crate::Branch::migrate)
/// renames the old body to name `channel:` and moves it to that rule's
/// identity, leaving nothing under the entity it stood under; the rule
/// written again is left as it is and still fires. Retracting the
/// renamed rule leaves the one written again alone.
async fn rewritten_beside_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let (control, earlier) = synced_control_rule(&branch, operator).await?;
    let rewritten = ping(Some("session:tab"))?;
    let channel = ping(Some("channel:"))?;
    for other in [&earlier, &control.this(), &channel.this()] {
        assert_ne!(rewritten.this(), *other, "a rule of its own");
    }
    branch
        .transaction()
        .assert(rewritten.clone())
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    assert_eq!(
        pinged_into_tab(&stack, operator, "cmd:1").await?,
        vec![Value::Entity("doc:t".parse()?)],
        "the rule written again fires beside the old body"
    );

    let upgraded = branch.migrate().perform(operator).await?.rules;
    branch.refresh(operator).await?;
    assert_eq!(upgraded.renamed, vec![earlier.clone()], "{upgraded:?}");
    assert_eq!(
        upgraded.reinstalled,
        vec![(earlier.clone(), channel.this())],
        "{upgraded:?}"
    );
    for (entity, body) in [
        (&earlier, None),
        (&channel.this(), Some(channel.stored())),
        (&rewritten.this(), Some(rewritten.stored())),
    ] {
        let held: Vec<Value> = committed(&branch, operator, "dialog.rule/source", entity)
            .await?
            .into_iter()
            .map(|fact| fact.is)
            .collect();
        assert_eq!(held, body.into_iter().collect::<Vec<_>>(), "{entity}");
    }
    let stack = branch.stack().perform(operator).await?;
    assert_eq!(
        pinged_into_tab(&stack, operator, "cmd:2").await?,
        vec![Value::Entity("doc:t".parse()?)],
        "the rule written again still fires"
    );

    branch
        .transaction()
        .retract(channel.clone())
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    assert!(
        committed(&branch, operator, "dialog.rule/source", &channel.this())
            .await?
            .is_empty(),
        "the renamed rule is retracted"
    );
    let stack = branch.stack().perform(operator).await?;
    assert_eq!(
        pinged_into_tab(&stack, operator, "cmd:3").await?,
        vec![Value::Entity("doc:t".parse()?)],
        "the rule written again fires alone"
    );
    Ok(())
}

/// Every `dialog.rule/*` fact on `of` committed to `branch`'s tree, as
/// its attribute and value, sorted.
async fn rule_facts<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    of: &Entity,
) -> Result<Vec<(String, Value)>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().of(of.clone()))
        .to_owned()
        .perform(env)
        .await?
        .try_collect()
        .await?;
    let mut facts: Vec<(String, Value)> = facts
        .into_iter()
        .map(|fact| (fact.the.to_string(), fact.is))
        .filter(|(the, _)| the.starts_with("dialog.rule/"))
        .collect();
    facts.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    facts.dedup();
    Ok(facts)
}

/// 0.5.0 stored rules that differ only in the layer they name under one
/// entity, with one set of index facts. Retracting one of them there took the
/// index of the other, whose body stayed
/// (`fixtures/v0.5.0-one-of-two-retracted.json`). An `uninstall` of that other
/// rule on this release finds no such body, and the upgrade does not install
/// the rule again from it: it withdraws the body and says so. A rule that was
/// not uninstalled is moved from such a body as from any.
async fn unindexed_body_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    use dialog_query::rule::statement::{RuleFact, index_attrs};
    use dialog_query::rule::{DeductiveRule, Rule};
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../repository/branch/transaction/fixtures/v0.5.0-one-of-two-retracted.json"
    ))?;
    let source = "dialog.rule/source";
    for captured in fixture["rules"].as_array().context("rules")? {
        let kind = captured["kind"].as_str().context("a kind")?;
        let shared: Entity = captured["left"].as_str().context("an entity")?.parse()?;
        let facts = captured["facts"].as_array().context("facts")?;
        let [fact] = facts.as_slice() else {
            anyhow::bail!("0.5.0 left the body alone: {facts:?}");
        };
        assert_eq!(fact[0], source);
        let hex = fact[2]["bytes:"].as_str().context("a body")?;
        let left: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16))
            .collect::<Result<_, _>>()?;
        let (rule, own, stored) = match kind {
            "deduce" => {
                let rule = DeductiveRule::decode(&left).map_err(anyhow::Error::msg)?;
                let (own, stored) = (rule.this(), rule.stored());
                (Rule::Deductive(rule), own, stored)
            }
            _ => {
                let rule = InductiveRule::decode(&left).map_err(anyhow::Error::msg)?;
                let (own, stored) = (rule.this(), rule.stored());
                (Rule::Inductive(rule), own, stored)
            }
        };
        assert_ne!(own, shared, "{kind}");
        for uninstalled in [true, false] {
            let repo = test_repo(operator, peer).await;
            let branch = repo.branch("main").open().perform(operator).await?;
            let mut brought = Changes::new();
            let is = Value::Bytes(left.clone());
            associate(&mut brought, source.parse()?, &shared, is);
            arrive(&branch, operator, brought).await?;
            branch.refresh(operator).await?;
            if uninstalled {
                let installs = branch.transaction().assert(&rule);
                installs.commit().publish().perform(operator).await?;
                branch.refresh(operator).await?;
                let mut takes = branch.transaction();
                for the in index_attrs() {
                    for fact in committed(&branch, operator, the.as_str(), &own).await? {
                        takes = takes.retract(RuleFact {
                            the: fact.the,
                            of: fact.of,
                            is: fact.is,
                        });
                    }
                }
                takes.commit().publish().perform(operator).await?;
                branch.refresh(operator).await?;
                let stays = committed(&branch, operator, source, &shared).await?;
                assert_eq!(stays.len(), 1, "{kind}: nothing finds the body");
            }
            let upgraded = branch.migrate().perform(operator).await?.rules;
            branch.refresh(operator).await?;
            let moved = vec![(shared.clone(), own.clone())];
            let (listed, other) = match uninstalled {
                true => (&upgraded.uninstalled, &upgraded.reinstalled),
                false => (&upgraded.reinstalled, &upgraded.uninstalled),
            };
            assert_eq!(*listed, moved, "{kind}: {upgraded:?}");
            assert!(other.is_empty(), "{kind}: {upgraded:?}");
            let stays = committed(&branch, operator, source, &shared).await?;
            assert!(stays.is_empty(), "{kind}: {stays:?}");
            let bodies = committed(&branch, operator, source, &own).await?;
            assert!(
                matches!(bodies.as_slice(), [one] if one.is == stored),
                "{kind}: {bodies:?}"
            );
            for the in index_attrs() {
                let found = committed(&branch, operator, the.as_str(), &own).await?;
                assert!(!uninstalled || found.is_empty(), "{kind}: {found:?}");
            }
            let again = branch.migrate().perform(operator).await?.rules;
            assert_eq!(again, crate::RulesUpgraded::default(), "{kind}");
        }
    }
    Ok(())
}

/// The release before this one stored rules that differ only in the
/// layer they name under one entity, that of the rule naming none, with
/// every fact an install writes. A rule naming `mail:box` stored there
/// beside one whose body moves (one naming `session:tab`, and one naming
/// `control:`, which is renamed as it moves) is left as it is, with its
/// body and its indexes, and reported; only the body that moves is
/// withdrawn from the entity, and it is installed under its own
/// identity. A second run reports the rule naming `mail:box` again and
/// commits nothing. So it is where a third rule was retracted there, which
/// took the index all of them share: the body that is left stays, though
/// nothing else is stored beside it.
async fn left_beside_moved_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (other, lands, indexed) in [
        ("session:tab", "session:tab", true),
        ("control:", "channel:", true),
        ("session:tab", "session:tab", false),
        ("control:", "channel:", false),
    ] {
        let written = |the: &str| match indexed {
            true => !the.starts_with("dialog.source/"),
            false => the == "dialog.rule/source",
        };
        let repo = test_repo(operator, peer).await;
        let branch = repo.branch("main").open().perform(operator).await?;
        let shared = ping(None)?.this();
        let mail = ping(Some("mail:box"))?;
        let moving = ping(Some(other))?;
        let landed = ping(Some(lands))?;
        for rule in [&mail, &moving, &landed] {
            assert_ne!(rule.this(), shared, "{other}: stored under another entity");
        }
        let mut stored = Changes::new();
        for rule in [&mail, &moving] {
            let mut installed = Changes::new();
            rule.clone().assert(&mut installed);
            // The rule's own facts, as the earlier release wrote them:
            // it wrote no source map.
            for (of, the, change) in installed.iter() {
                if let dialog_corpus::Change::Assert(..) = change
                    && *of == rule.this()
                    && written(the.as_str())
                {
                    associate(&mut stored, the.clone(), &shared, change.value().clone());
                }
            }
        }
        arrive(&branch, operator, stored).await?;
        branch.refresh(operator).await?;
        assert_eq!(
            committed(&branch, operator, "dialog.rule/source", &shared)
                .await?
                .len(),
            2,
            "{other}: two bodies under the shared entity"
        );
        // What the rule naming `mail:box` holds there, body and indexes:
        // the facts its install writes of the rule, under the shared
        // entity, but the source map the earlier release did not write.
        let mut alone = Changes::new();
        mail.clone().assert(&mut alone);
        let mut expected: Vec<(String, Value)> = alone
            .iter()
            .filter(|(of, the, _)| **of == mail.this() && written(the.as_str()))
            .filter_map(|(_, the, change)| match change {
                dialog_corpus::Change::Assert(..) => {
                    Some((the.to_string(), change.value().clone()))
                }
                _ => None,
            })
            .collect();
        expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        expected.dedup();
        assert_eq!(
            expected.iter().any(|(the, _)| the != "dialog.rule/source"),
            indexed,
            "{other}: the indexes of the rule naming mail:box"
        );

        let upgraded = branch.migrate().perform(operator).await?.rules;
        branch.refresh(operator).await?;
        let mail_box: Entity = "mail:box".parse()?;
        assert_eq!(
            upgraded.unknown_layers,
            vec![(shared.clone(), mail_box.clone())],
            "{other}: {upgraded:?}"
        );
        assert_eq!(
            upgraded.reinstalled,
            vec![(shared.clone(), landed.this())],
            "{other}: {upgraded:?}"
        );
        assert!(upgraded.revision.is_some(), "{other}: committed");
        assert_eq!(
            rule_facts(&branch, operator, &shared).await?,
            expected,
            "{other}: the rule naming mail:box keeps its body and its indexes, alone"
        );
        assert_eq!(
            committed(&branch, operator, "dialog.rule/source", &landed.this())
                .await?
                .into_iter()
                .map(|fact| fact.is)
                .collect::<Vec<_>>(),
            vec![landed.stored()],
            "{other}: the body that moved, under its own identity"
        );

        let again = branch.migrate().perform(operator).await?.rules;
        assert_eq!(
            again.unknown_layers,
            vec![(shared.clone(), mail_box)],
            "{other}: reported again: {again:?}"
        );
        assert!(again.reinstalled.is_empty(), "{other}: {again:?}");
        assert!(again.rewritten.is_empty(), "{other}: {again:?}");
        assert_eq!(again.revision, None, "{other}: {again:?}");
        branch.refresh(operator).await?;
        assert_eq!(
            rule_facts(&branch, operator, &shared).await?,
            expected,
            "{other}: a second run leaves it as it is"
        );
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

            #[dialog_common::test]
            async fn it_lists_what_an_earlier_release_declared_under_another_name() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                legacy_declarations_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_fires_an_inductive_rule_written_into_a_session_layer() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                inductive_in_session_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_runs_no_rule_staged_into_a_channel() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                staged_channel_rule_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_refuses_an_invalid_rule_body_written_into_a_layer() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                invalid_body_in_layers_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_refuses_a_named_layer_on_a_branch_without_a_stack() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                no_stack_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_delivers_the_write_creating_a_layer_once() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                first_write_subscription_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_derives_from_a_write_creating_a_layer() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                rule_derived_subscription_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_creates_a_layer_written_at_once_through_two_clones_once() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                concurrent_creation_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_writes_nothing_of_a_refused_commit() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                refused_commit_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_upgrades_around_a_rule_naming_a_layer_of_no_scheme() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                upgrade_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_installs_no_uninstalled_rule_from_a_body_without_its_index() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                unindexed_body_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_leaves_a_rule_naming_a_layer_of_no_scheme_beside_one_that_moves()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                left_beside_moved_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_rule_head_into_a_layer_a_branch_without_a_stack_lacks()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                no_stack_rule_head_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_lands_what_a_snapshot_commit_writes_into_its_session_layer() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                snapshot_session_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reports_what_it_sets_aside_once_per_rule_and_reason_where_a_query_reads_it()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                set_aside_report_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_fires_a_rule_written_again_beside_its_control_body() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                rewritten_beside_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_renames_a_rule_naming_control_on_upgrade() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                control_rename_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_keeps_what_a_renamed_rule_needs_derived() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                needing_rename_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reports_a_layer_bound_that_may_match_differently_on_upgrade() -> Result<()>
            {
                let $root = $make;
                let (session, peer) = $session;
                ordered_layer_scenario(&session, &peer).await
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
