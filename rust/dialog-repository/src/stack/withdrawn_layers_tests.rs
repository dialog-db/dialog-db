//! A durable layer whose declaration a commit withdraws takes no write
//! from that commit, nor from the later links of its chain until one
//! declares it again; and a chain of links that declare, withdraw and
//! write leaves every layer, what a withdrawn one still holds included,
//! as the same links published one at a time leave it
//! (dialog-db/dialog-db#1039). Run on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::slice::from_ref;

use anyhow::{Result, anyhow};
use dialog_corpus::{
    Cardinality, Changes, Entity, Relation, Selector, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeQuery, InductiveRule, Premise, Proposition, Term};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{CommitError, LayerDeclaration, LayerType, Stack, StackBatch, session_layer};

/// The durable layers the fixture declares.
const DURABLE: [&str; 2] = ["memory:notes", "memory:other"];

/// Every layer a chain writes into.
const LAYERS: [&str; 5] = [
    "memory:",
    "memory:notes",
    "memory:other",
    "session:",
    "session:a",
];

/// The channels a chain writes into, which hold nothing: a write lands
/// on the outside end, and moves the channel's revision.
const CHANNELS: [&str; 2] = ["channel:", "channel:mail"];

/// The relations written, by a link or by a rule.
const RELATIONS: [&str; 4] = ["doc/tag", "doc/copy", "doc/at", "doc/moved"];

/// One thing a link does.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Act {
    /// Assert `doc/tag`, the value, in the layer.
    Tag(&'static str, &'static str),
    /// Retract it.
    Untag(&'static str, &'static str),
    /// Declare the durable layer.
    Declare(&'static str),
    /// Withdraw its declaration.
    Withdraw(&'static str),
    /// Write [`noting_rule`] into the layer.
    Rule(&'static str),
    /// Dispatch a command whose rule declares the durable layer.
    Restore(&'static str),
    /// Dispatch a command whose rule withdraws its declaration.
    Drop(&'static str),
}

use Act::{Declare, Drop, Restore, Rule, Tag, Untag, Withdraw};

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn declaration(layer: &str) -> LayerDeclaration {
    LayerDeclaration::new(entity(layer), LayerType::Branch)
}

/// The writes of one link.
fn changes(link: &[Act]) -> Result<Changes> {
    let mut changes = Changes::new();
    let the: Relation = "doc/tag".parse()?;
    let doc = entity("doc:1");
    for act in link {
        match *act {
            Tag(is, "memory:") => changes.associate(
                the.clone(),
                doc.clone(),
                Value::String(is.into()),
                Cardinality::Many,
            ),
            Tag(is, layer) => changes.associate_in(
                entity(layer),
                the.clone(),
                doc.clone(),
                Value::String(is.into()),
                Cardinality::Many,
            ),
            Untag(is, "memory:") => {
                changes.dissociate(the.clone(), doc.clone(), Value::String(is.into()));
            }
            Untag(is, layer) => {
                changes.dissociate_in(
                    entity(layer),
                    the.clone(),
                    doc.clone(),
                    Value::String(is.into()),
                );
            }
            Declare(layer) => declaration(layer).assert(&mut changes),
            Withdraw(layer) => declaration(layer).retract(&mut changes),
            Restore(layer) | Drop(layer) => changes.associate_in(
                entity("channel:"),
                match act {
                    Restore(_) => "cmd/restore",
                    _ => "cmd/drop",
                }
                .parse()?,
                entity(layer),
                Value::Entity(entity("branch:")),
                Cardinality::One,
            ),
            Rule(layer) => {
                let mut rule = Changes::new();
                noting_rule()?.assert(&mut rule);
                changes.merge(rule.into_layer(entity(layer)));
            }
        }
    }
    Ok(changes)
}

/// A `doc/tag` premise in `layer`, binding `?this` and `?tag`.
fn tagged(layer: &str) -> serde_json::Value {
    json!({
        "assert": { "with": {
            "tag": { "the": "doc/tag", "as": "text:", "in": layer, "cardinality": "many" }
        } },
        "where": {
            "this": { "?": { "name": "this" } },
            "tag": { "?": { "name": "tag" } }
        }
    })
}

/// A rule concluding `the` in `layer` from `field`, a variable of `when`.
fn rule(
    the: &str,
    layer: &str,
    kind: &str,
    field: &str,
    when: Vec<serde_json::Value>,
) -> Result<InductiveRule> {
    let mut with = serde_json::Map::new();
    with.insert(
        field.into(),
        json!({ "the": the, "as": kind, "in": layer, "cardinality": "many" }),
    );
    Ok(serde_json::from_value(
        json!({ "assert!": { "with": with }, "when": when }),
    )?)
}

/// Copies a tag of `memory:` into `memory:notes` where it is not there,
/// whichever layer the rule is written into.
fn noting_rule() -> Result<InductiveRule> {
    let copy = json!({
        "tag": { "the": "doc/copy", "as": "text:", "in": "memory:notes", "cardinality": "many" }
    });
    let mut unwritten = tagged("memory:notes");
    unwritten["assert"]["with"] = copy.clone();
    Ok(serde_json::from_value(json!({
        "assert!": { "with": copy },
        "when": [tagged("memory:")],
        "unless": [unwritten],
    }))?)
}

/// A `session:` premise on `the` of any entity, binding `?value`.
fn in_session(the: &str, kind: &str) -> serde_json::Value {
    json!({
        "assert": { "with": {
            "value": { "the": the, "as": kind, "in": "session:" }
        } },
        "where": {
            "this": { "?": { "name": "layer" } },
            "value": { "?": { "name": "value" } }
        }
    })
}

/// A stack over a primary that declares [`DURABLE`], with a tag in each,
/// and that holds `rules`.
async fn fixture<S: PeerSpace>(
    (session, peer): &(Peer<S, Session>, Peer<S>),
    rules: Vec<InductiveRule>,
) -> Result<Stack> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction();
    for layer in DURABLE {
        transaction = transaction.assert(declaration(layer));
    }
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(session).await?;
    let stack = branch.stack().perform(session).await?;
    stack
        .assert(changes(&[
            Tag("held", "memory:notes"),
            Tag("held", "memory:other"),
        ])?)
        .perform(session)
        .await?;
    Ok(stack)
}

/// The rules a [`Restore`] and a [`Drop`] fire: `polarity`,
/// `dialog.layer/type` of the layer the command `the` is of.
fn declaring(polarity: &str, the: &str) -> Result<InductiveRule> {
    let mut rule = serde_json::Map::new();
    rule.insert(
        polarity.into(),
        json!({ "with": { "kind": { "the": "dialog.layer/type", "as": "Entity" } } }),
    );
    rule.insert(
        "when".into(),
        json!([{
            "assert": { "with": {
                "kind": { "the": the, "as": "Entity", "in": "channel:" }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "kind": { "?": { "name": "kind" } }
            }
        }]),
    );
    Ok(serde_json::from_value(rule.into())?)
}

/// The rules of the generated chains: a [`Restore`] and a [`Drop`] do what
/// they say, a tag two layers hold is copied, a
/// tag of `memory:` is noted with the revision the primary stood at, and
/// with the one `session:a` did.
fn rules() -> Result<Vec<InductiveRule>> {
    Ok(vec![
        declaring("assert!", "cmd/restore")?,
        declaring("retract!", "cmd/drop")?,
        rule(
            "doc/copy",
            "memory:other",
            "text:",
            "tag",
            vec![tagged("memory:notes"), tagged("session:a")],
        )?,
        rule(
            "doc/at",
            "memory:notes",
            "Entity",
            "value",
            vec![
                tagged("memory:"),
                in_session("dialog.branch/revision", "Entity"),
            ],
        )?,
        rule(
            "doc/moved",
            "memory:other",
            "text:",
            "value",
            vec![
                tagged("memory:"),
                in_session("dialog.layer/revision", "text:"),
            ],
        )?,
    ])
}

/// What `stack` holds of [`RELATIONS`] of `doc:1`, layer by layer: the
/// text of a tag, and of a revision, which differs from one repository to
/// the next, how many there are.
async fn held<S: PeerSpace>(stack: &Stack, env: &Peer<S, Session>) -> Result<Vec<String>> {
    let mut held = Vec::new();
    for layer in LAYERS {
        for the in RELATIONS {
            let query = AttributeQuery::new(
                Term::from(QueryRelation::from(the.parse::<Relation>()?)),
                Term::from(entity("doc:1")),
                Term::var("v"),
                Term::blank(),
                Some(dialog_query::Cardinality::Many),
            )
            .with_layer(Term::Constant(Value::Entity(entity(layer))));
            let query = PremiseQuery::new(
                vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
                ["v"],
            )?;
            let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
            if matches!(the, "doc/at" | "doc/moved") {
                held.push(format!("{layer} {the} x{}", rows.len()));
                continue;
            }
            let mut rows: Vec<String> = rows
                .iter()
                .map(|row| format!("{layer} {the} {:?}", row.get("v")))
                .collect();
            rows.sort();
            held.extend(rows);
        }
    }
    Ok(held)
}

/// What `stack` holds, and what it holds once every durable layer is
/// declared again: what a withdrawn layer still holds.
async fn revealed<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
) -> Result<(Vec<Entity>, Vec<String>, Vec<String>)> {
    let layers = stack.layers();
    let before = held(stack, env).await?;
    let mut again = Changes::new();
    for layer in DURABLE {
        declaration(layer).assert(&mut again);
    }
    stack.assert(again).perform(env).await?;
    Ok((layers, before, held(stack, env).await?))
}

/// The layer `result` is refused for not being held, or `None` when it
/// was accepted. Any other failure is one.
fn refusal<T>(result: Result<T, CommitError>) -> Result<Option<String>> {
    match result {
        Ok(_) => Ok(None),
        Err(CommitError::UnboundLayer { layer, .. }) => Ok(Some(layer)),
        Err(other) => Err(anyhow!("{other:?}")),
    }
}

/// The chain of `links` staged through `stack`.
async fn staged<S: PeerSpace>(
    stack: &Stack,
    links: &[Vec<Act>],
    env: &Peer<S, Session>,
) -> Result<StackBatch, CommitError> {
    let batch = |link: &Vec<Act>| changes(link).expect("the changes of a link");
    let mut chain = stack
        .transaction()
        .assert(batch(&links[0]))
        .commit()
        .perform(env)
        .await?;
    for link in &links[1..] {
        chain = chain.assert(batch(link)).commit().perform(env).await?;
    }
    Ok(chain)
}

/// `links` published one at a time, and the ones that were accepted as
/// one chain, leave every layer alike; and each that was refused is
/// refused, for the same layer, as the next link of the chain of those
/// accepted before it. Answers the layer each was refused for.
async fn alike<S: PeerSpace>(
    peers: &(Peer<S, Session>, Peer<S>),
    links: &[Vec<Act>],
) -> Result<Vec<Option<String>>> {
    let env = &peers.0;
    let apart = fixture(peers, rules()?).await?;
    let mut accepted: Vec<Vec<Act>> = Vec::new();
    let mut refusals = Vec::new();
    for link in links {
        let alone = refusal(apart.assert(changes(link)?).perform(env).await)?;
        match &alone {
            None => {
                // What it asserted into a durable layer, and did not take
                // back itself, is read.
                let rows = held(&apart, env).await?;
                for act in link {
                    if let Tag(is, layer) = *act
                        && DURABLE.contains(&layer)
                        && !link.contains(&Untag(is, layer))
                    {
                        let row = format!("{layer} doc/tag {:?}", Some(Value::String(is.into())));
                        assert!(rows.contains(&row), "{links:?}: {link:?}: {rows:?}");
                    }
                }
                accepted.push(link.clone());
            }
            Some(_) => {
                let stack = fixture(peers, rules()?).await?;
                let mut chain = accepted.clone();
                chain.push(link.clone());
                assert_eq!(
                    refusal(staged(&stack, &chain, env).await)?,
                    alone,
                    "{links:?}: {link:?} after {accepted:?}"
                );
            }
        }
        refusals.push(alone);
    }
    if !accepted.is_empty() {
        let stack = fixture(peers, rules()?).await?;
        staged(&stack, &accepted, env)
            .await?
            .publish()
            .perform(env)
            .await?;
        assert_eq!(
            revealed(&stack, env).await?,
            revealed(&apart, env).await?,
            "{accepted:?}"
        );
    }
    Ok(refusals)
}

/// Chains written out: what each link of them is refused for.
async fn by_hand<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let notes = Some("memory:notes".to_string());
    // A link writes into a layer an earlier one withdrew, a tag and a rule.
    for write in [Tag("w", "memory:notes"), Rule("memory:notes")] {
        assert_eq!(
            alike(&peers, &[vec![Withdraw("memory:notes")], vec![write]]).await?,
            [None, notes.clone()],
            "{write:?}"
        );
        // One commit does both, in either order.
        for link in [
            vec![Withdraw("memory:notes"), write],
            vec![write, Withdraw("memory:notes")],
        ] {
            assert_eq!(
                alike(&peers, &[vec![Tag("p", "memory:")], link.clone()]).await?,
                [None, notes.clone()],
                "{link:?}"
            );
            assert_eq!(alike(&peers, from_ref(&link)).await?, from_ref(&notes));
        }
    }
    // A retraction loses nothing: one commit empties a layer and withdraws
    // it, in either order. A later link than the one that withdrew it
    // holds no such layer.
    let empty = Untag("held", "memory:notes");
    for link in [
        vec![Withdraw("memory:notes"), empty],
        vec![empty, Withdraw("memory:notes")],
        vec![Drop("memory:notes"), empty],
    ] {
        let links = [link, vec![Declare("memory:notes")]];
        assert_eq!(alike(&peers, &links).await?, [None, None], "{links:?}");
        let stack = fixture(&peers, rules()?).await?;
        staged(&stack, &links, &peers.0)
            .await?
            .publish()
            .perform(&peers.0)
            .await?;
        let rows = held(&stack, &peers.0).await?;
        assert!(
            !rows
                .iter()
                .any(|row| row.starts_with("memory:notes doc/tag")),
            "{links:?}: {rows:?}"
        );
    }
    assert_eq!(
        alike(&peers, &[vec![Withdraw("memory:notes")], vec![empty]]).await?,
        [None, notes.clone()]
    );
    // What decides is the declarations the link's rules leave.
    let write = Tag("w", "memory:notes");
    for (link, refused) in [
        (
            vec![Withdraw("memory:notes"), write, Restore("memory:notes")],
            None,
        ),
        (vec![write, Drop("memory:notes")], notes.clone()),
        (vec![Drop("memory:notes")], None),
    ] {
        let first = vec![Tag("p", "memory:")];
        assert_eq!(
            alike(&peers, &[first, link.clone()]).await?,
            [None, refused.clone()],
            "{link:?}"
        );
        assert_eq!(alike(&peers, from_ref(&link)).await?, from_ref(&refused));
    }
    // Withdrawn, declared again, and written into; and in one commit.
    assert_eq!(
        alike(
            &peers,
            &[
                vec![Withdraw("memory:notes")],
                vec![Declare("memory:notes")],
                vec![Tag("w", "memory:notes")],
            ]
        )
        .await?,
        [None, None, None]
    );
    assert_eq!(
        alike(
            &peers,
            &[
                vec![Tag("p", "memory:")],
                vec![
                    Withdraw("memory:notes"),
                    Declare("memory:notes"),
                    Tag("w", "memory:notes")
                ],
            ]
        )
        .await?,
        [None, None]
    );
    // A rule derives into the withdrawn layer, and in the commit that
    // withdraws it: set aside, writing nothing there.
    for links in [
        vec![vec![Withdraw("memory:notes")], vec![Tag("p", "memory:")]],
        vec![vec![Withdraw("memory:notes"), Tag("p", "memory:")]],
        vec![
            vec![Rule("memory:notes")],
            vec![Withdraw("memory:notes")],
            vec![Tag("p", "memory:")],
            vec![Declare("memory:notes")],
            vec![Tag("q", "memory:")],
        ],
    ] {
        let accepted = vec![None; links.len()];
        assert_eq!(alike(&peers, &links).await?, accepted, "{links:?}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_write_into_a_layer_the_chain_withdrew() -> Result<()> {
    by_hand(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_write_into_a_layer_the_chain_withdrew_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    by_hand(filesystem_session_with_peer(root.path()).await?).await
}

/// A link reads the branch metadata, and the revisions the stack records
/// of its layers, as they stand once the links before it have published:
/// a rule joining a tag with one leaves a row for each link that wrote a
/// tag.
async fn reads_revisions<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let links = [
        vec![Tag("one", "memory:"), Tag("s", "session:a")],
        vec![Tag("two", "memory:"), Tag("t", "session:a")],
        vec![Tag("three", "memory:"), Tag("m", "channel:mail")],
        vec![Tag("four", "memory:"), Tag("m", "channel:mail")],
        vec![Tag("five", "memory:"), Tag("c", "channel:")],
        vec![Tag("six", "memory:")],
    ];
    assert_eq!(alike(&peers, &links).await?, vec![None; links.len()]);
    let stack = fixture(&peers, rules()?).await?;
    let env = &peers.0;
    staged(&stack, &links, env)
        .await?
        .publish()
        .perform(env)
        .await?;
    let held = held(&stack, env).await?;
    assert!(
        held.contains(&"memory:notes doc/at x6".to_string()),
        "{held:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_revisions_of_the_link_before() -> Result<()> {
    reads_revisions(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_revisions_of_the_link_before_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    reads_revisions(filesystem_session_with_peer(root.path()).await?).await
}

/// The next of a sequence of numbers `state` names, below `bound`.
fn next(state: &mut u64, bound: usize) -> usize {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    (*state % bound as u64) as usize
}

/// The links of the chain `seed` names: one to five, of one to three acts.
fn generated(seed: u64) -> Vec<Vec<Act>> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for _ in 0..8 {
        next(&mut state, 2);
    }
    let links = 1 + next(&mut state, 5);
    (0..links)
        .map(|_| {
            let acts = 1 + next(&mut state, 3);
            (0..acts)
                .map(|_| {
                    let durable = DURABLE[next(&mut state, DURABLE.len())];
                    let layer = LAYERS[next(&mut state, LAYERS.len())];
                    let channel = CHANNELS[next(&mut state, CHANNELS.len())];
                    let tag = ["one", "two", "held"][next(&mut state, 3)];
                    match next(&mut state, 12) {
                        0..4 => Tag(tag, layer),
                        4 => Untag(tag, layer),
                        5 | 6 => Withdraw(durable),
                        7 => Declare(durable),
                        8 => Tag(tag, channel),
                        9 => Restore(durable),
                        10 => Drop(durable),
                        _ => Rule(durable),
                    }
                })
                .collect()
        })
        .collect()
}

/// The chains `seeds` name, each [`alike`], some of them refused.
async fn over<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>), seeds: u64) -> Result<()> {
    let mut refused = 0;
    for seed in 1..=seeds {
        refused += alike(&peers, &generated(seed))
            .await
            .map_err(|error| anyhow!("seed {seed}: {error}"))?
            .iter()
            .flatten()
            .count();
    }
    assert!(refused > 0, "some chain writes into a layer it withdrew");
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_declared_and_withdrawn_layers_as_links_apart_do() -> Result<()> {
    over(test_session_with_peer().await, 60).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_declared_and_withdrawn_layers_as_links_apart_do_on_the_filesystem() -> Result<()>
{
    let root = tempfile::tempdir()?;
    over(filesystem_session_with_peer(root.path()).await?, 20).await
}

/// A rule that derives into a layer an earlier link of the chain has
/// withdrawn is set aside alone. One that derives into a layer its own
/// commit withdraws writes there, and no read answers it. `session:` says
/// which under `dialog.rule/set-aside` of the rule, the commit lands, and
/// the other rules it fires write. What the layer holds is read again once
/// it is declared again, with what the rule writes from then on.
async fn sets_the_rule_aside<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let (notes, other) = (entity("memory:notes"), entity("memory:other"));
    let kept = rule(
        "doc/copy",
        "memory:other",
        "text:",
        "tag",
        vec![tagged("memory:")],
    )?;
    for (links, written) in [
        (
            vec![vec![Withdraw("memory:notes")], vec![Tag("p", "memory:")]],
            false,
        ),
        (
            vec![vec![Withdraw("memory:notes"), Tag("p", "memory:")]],
            true,
        ),
        (vec![vec![Drop("memory:notes"), Tag("p", "memory:")]], true),
    ] {
        let mut held_rules = vec![noting_rule()?, kept.clone()];
        held_rules.extend([
            declaring("assert!", "cmd/restore")?,
            declaring("retract!", "cmd/drop")?,
        ]);
        let stack = fixture(&peers, held_rules).await?;
        staged(&stack, &links, env)
            .await?
            .publish()
            .perform(env)
            .await?;
        assert!(!stack.layers().contains(&notes), "{links:?}");
        let own = stack
            .layer(&session_layer())
            .and_then(|layer| layer.ephemeral().cloned())
            .expect("its own layer");
        let reasons = |rule: &InductiveRule| -> Result<Vec<Value>> {
            Ok(own
                .scan(
                    &Selector::new()
                        .the("dialog.rule/set-aside".parse::<Relation>()?)
                        .of(rule.this()),
                )
                .into_iter()
                .map(|fact| fact.is)
                .collect())
        };
        let aside = reasons(&noting_rule()?)?;
        assert!(
            matches!(&aside[..], [Value::String(why)] if why.contains("memory:notes")),
            "{links:?}: {aside:?}"
        );
        assert!(reasons(&kept)?.is_empty(), "{links:?}");
        let copied = |layer: &Entity, tag: &str| {
            format!("{layer} doc/copy {:?}", Some(Value::String(tag.into())))
        };
        let rows = held(&stack, env).await?;
        assert!(rows.contains(&copied(&other, "p")), "{links:?}: {rows:?}");

        stack
            .assert(changes(&[Declare("memory:notes")])?)
            .perform(env)
            .await?;
        stack
            .assert(changes(&[Tag("q", "memory:")])?)
            .perform(env)
            .await?;
        let rows = held(&stack, env).await?;
        let tag = format!("{notes} doc/tag {:?}", Some(Value::String("held".into())));
        assert!(rows.contains(&tag), "{links:?}: {rows:?}");
        assert!(rows.contains(&copied(&notes, "q")), "{links:?}: {rows:?}");
        assert_eq!(
            rows.contains(&copied(&notes, "p")),
            written,
            "{links:?}: {rows:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_rule_deriving_into_a_withdrawn_layer() -> Result<()> {
    sets_the_rule_aside(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_rule_deriving_into_a_withdrawn_layer_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    sets_the_rule_aside(filesystem_session_with_peer(root.path()).await?).await
}

/// The durable layers are listed by name, whatever order they were
/// declared in and whether one was withdrawn in between.
#[dialog_common::test]
async fn it_lists_durable_layers_by_name() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let stack = fixture(&peers, Vec::new()).await?;
    let listed = stack.layers();
    for link in [
        vec![Withdraw("memory:notes")],
        vec![Declare("memory:notes")],
        vec![Withdraw("memory:notes"), Withdraw("memory:other")],
        vec![Declare("memory:other")],
        vec![Declare("memory:notes")],
    ] {
        stack.assert(changes(&link)?).perform(env).await?;
    }
    assert_eq!(stack.layers(), listed);
    assert_eq!(stack.primary().stack().perform(env).await?.layers(), listed);
    Ok(())
}

/// A commit whose write is refused writes nothing, and the refusal names
/// the least layer, and the least attribute written into it, whatever
/// order they were written in.
async fn names_the_least<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    for withdrawing in [false, true] {
        let stack = fixture(&peers, rules()?).await?;
        let (head, rows) = (stack.primary().revision(), held(&stack, env).await?);
        let layers = match withdrawing {
            true => DURABLE,
            false => ["memory:none", "memory:nowhere"],
        };
        let mut writes = Vec::new();
        for layer in layers {
            for the in ["doc/tag", "doc/copy", "z/last", "a/first"] {
                writes.push((layer, the));
            }
        }
        for turn in 0..writes.len() {
            writes.rotate_left(1);
            let mut batch = Changes::new();
            for (at, (layer, the)) in writes.iter().enumerate() {
                batch.associate_in(
                    entity(layer),
                    the.parse()?,
                    entity(&format!("doc:{at}")),
                    Value::String("w".into()),
                    Cardinality::Many,
                );
            }
            if withdrawing {
                for layer in layers {
                    declaration(layer).retract(&mut batch);
                }
            }
            let refused = stack.assert(batch).perform(env).await;
            assert!(
                matches!(
                    &refused,
                    Err(CommitError::UnboundLayer { layer, attribute })
                        if layer == layers[0] && attribute == "a/first"
                ),
                "{turn}: {:?}",
                refused.err()
            );
        }
        assert_eq!(stack.primary().revision(), head);
        assert_eq!(held(&stack, env).await?, rows);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_names_the_least_write_it_refuses() -> Result<()> {
    names_the_least(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_names_the_least_write_it_refuses_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    names_the_least(filesystem_session_with_peer(root.path()).await?).await
}

/// A rule reading `read` of an entity in `from`, and asserting the value as
/// `write` of it into `into`.
fn copying(read: &str, from: &str, write: &str, into: &str) -> Result<InductiveRule> {
    let text = |the: &str, layer: &str| json!({ "the": the, "as": "text:", "in": layer, "cardinality": "many" });
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "tag": text(write, into) } },
        "when": [{
            "assert": { "with": { "tag": text(read, from) } },
            "where": {
                "this": { "?": { "name": "this" } },
                "tag": { "?": { "name": "tag" } }
            }
        }]
    }))?)
}

/// A rule retracting the declaration of a layer that has a `doc/copy` in
/// `from`.
fn retiring(from: &str) -> Result<InductiveRule> {
    let kind = json!({ "the": "dialog.layer/type", "as": "Entity" });
    let copy = json!({ "the": "doc/copy", "as": "text:", "in": from, "cardinality": "many" });
    Ok(serde_json::from_value(json!({
        "retract!": { "with": { "kind": kind } },
        "when": [
            {
                "assert": { "with": { "kind": kind } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "kind": { "?": { "name": "kind" } }
                }
            },
            {
                "assert": { "with": { "tag": copy } },
                "where": { "this": { "?": { "name": "this" } } }
            }
        ]
    }))?)
}

/// Rules that write into a layer and then, reading what they wrote,
/// withdraw it do both: the withdrawal stands, and what every rule wrote is
/// hidden until the layer is declared again. Each rule that wrote is
/// reported. So it is for two layers whose copies withdraw each other.
async fn lets_a_withdrawal_by_rules_stand<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let (notes, other) = ("memory:notes", "memory:other");
    let text = |text: &str| Value::String(text.into());
    let read = async |stack: &Stack, the: &str, of: &Entity, layer: &str| -> Result<Vec<Value>> {
        let query = AttributeQuery::new(
            Term::from(QueryRelation::from(the.parse::<Relation>()?)),
            Term::from(of.clone()),
            Term::var("v"),
            Term::blank(),
            Some(dialog_query::Cardinality::Many),
        )
        .with_layer(Term::Constant(Value::Entity(entity(layer))));
        let query = PremiseQuery::new(
            vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
            ["v"],
        )?;
        let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
        Ok(rows
            .iter()
            .filter_map(|row| row.get("v").cloned())
            .collect())
    };

    // `doc/copy` into `memory:notes` retires it; `doc/echo` is unrelated.
    let copy = copying("doc/tag", "memory:", "doc/copy", notes)?;
    let echo = copying("doc/tag", "memory:", "doc/echo", notes)?;
    let retire = retiring(notes)?;
    let rules = vec![copy.clone(), echo.clone(), retire.clone()];
    let one = (
        rules,
        vec![notes],
        vec![other],
        vec!["doc/copy", "doc/echo"],
    );
    // Each layer has a copy of the other's entity, which retires the other.
    let into_notes = copying("doc/tag", "memory:", "doc/copy", notes)?;
    let into_other = copying("doc/tag", "memory:", "doc/copy", other)?;
    let rules = vec![into_notes, into_other, retiring(notes)?, retiring(other)?];
    let both = (rules, vec![notes, other], vec![], vec!["doc/copy"]);

    for (rules, retired, kept, relations) in [one, both] {
        let stack = fixture(&peers, rules.clone()).await?;
        let mut write = Changes::new();
        for layer in &retired {
            write.associate(
                "doc/tag".parse()?,
                entity(layer),
                text("p"),
                Cardinality::Many,
            );
        }
        stack.assert(write).perform(env).await?;
        for layer in &retired {
            assert!(!stack.layers().contains(&entity(layer)), "{layer}");
        }
        for layer in &kept {
            assert!(stack.layers().contains(&entity(layer)), "{layer}");
        }
        for rule in &rules {
            let said = read(&stack, "dialog.rule/set-aside", &rule.this(), "session:").await?;
            let into = retired.iter().find(|layer| {
                relations.iter().any(|the| {
                    copying("doc/tag", "memory:", the, layer)
                        .is_ok_and(|copying| copying.this() == rule.this())
                })
            });
            assert_eq!(said.is_empty(), into.is_none(), "{said:?}");
            for why in &said {
                let Value::String(why) = why else {
                    panic!("{why:?}");
                };
                let layer = into.expect("a rule that wrote");
                assert!(
                    why.contains(&format!(
                        "into {layer}, whose declaration the commit withdraws"
                    )),
                    "{why}"
                );
            }
        }
        for layer in &retired {
            assert!(
                read(&stack, "doc/copy", &entity(retired[0]), layer)
                    .await?
                    .is_empty()
            );
        }

        // Declared again, with the retiring rules gone, it holds the lot.
        let mut again = Changes::new();
        for rule in &rules {
            rule.clone().retract(&mut again);
        }
        for layer in &retired {
            declaration(layer).assert(&mut again);
        }
        stack.assert(again).perform(env).await?;
        for layer in &retired {
            for the in &relations {
                for of in &retired {
                    assert_eq!(
                        read(&stack, the, &entity(of), layer).await?,
                        [text("p")],
                        "{the} of {of} in {layer}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_lets_a_withdrawal_by_rules_stand() -> Result<()> {
    lets_a_withdrawal_by_rules_stand(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lets_a_withdrawal_by_rules_stand_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    lets_a_withdrawal_by_rules_stand(filesystem_session_with_peer(root.path()).await?).await
}
