//! A command is answered whole or refused (#2507): where one rule takes a
//! value out and another that is to put it elsewhere cannot write, 0.5.0
//! refused the commit, and so does this release. A plain save lands whatever
//! a rule over it cannot write, since the rule may be a peer's.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, ensure};
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{DeductiveRule, InductiveRule};
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};
use std::slice::from_ref;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError};

const LIST: &str = "list:1";

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The entries of a list, each under its position.
fn entry() -> Json {
    json!({
        "the": { "domain": "todo.order", "keyed": "sequence" },
        "cardinality": "many",
        "as": "text:"
    })
}

/// A premise reading `fields` of `domain`, each into the variable beside it.
fn reads(domain: &str, fields: &[(&str, &str)]) -> Json {
    let mut with = serde_json::Map::new();
    let mut place = serde_json::Map::new();
    for (field, variable) in fields {
        with.insert(
            field.to_string(),
            json!({ "the": format!("{domain}/{field}") }),
        );
        place.insert(field.to_string(), var(variable));
    }
    json!({ "assert": { "with": with }, "where": place })
}

/// Takes the entry at the position `from` of `domain` out of its list.
fn takes(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "retract!": { "with": { "entry": entry() } },
        "when": [
            {
                "assert": { "with": {
                    "list": { "the": format!("{domain}/list"), "as": "entity:" },
                    "from": { "the": format!("{domain}/from"), "as": "text:" }
                } },
                "where": { "list": var("this"), "from": var("entry/key") }
            },
            {
                "assert": { "with": { "entry": entry() } },
                "where": {
                    "this": var("this"),
                    "entry": var("entry"),
                    "entry/key": var("entry/key")
                }
            }
        ]
    }))?)
}

/// Writes `head` of the list, for each match of `fields` of `domain`.
fn puts(head: Json, domain: &str, fields: &[(&str, &str)]) -> Result<InductiveRule> {
    let mut premise = reads(domain, fields);
    premise["assert"]["with"]["list"] = json!({ "the": format!("{domain}/list"), "as": "entity:" });
    premise["where"]["list"] = var("this");
    if let Some(item) = premise["assert"]["with"].get_mut("item") {
        item["as"] = json!("text:");
    }
    Ok(serde_json::from_value(json!({
        "assert!": { "with": head },
        "when": [premise]
    }))?)
}

/// Puts the item of `domain` into the list at the position `key`.
fn files(domain: &str) -> Result<InductiveRule> {
    let fields = [("item", "entry"), ("key", "entry/key")];
    puts(json!({ "entry": entry() }), domain, &fields)
}

/// The facts of `domain` that ask for `item` at `key`, and for the entry at
/// N5 to go.
fn asks(domain: &str, of: &str, key: Value) -> Result<Changes> {
    let list: Entity = LIST.parse()?;
    let mut facts = Changes::new();
    for (name, is) in [
        ("list", Value::Entity(list)),
        ("from", Value::String("N5".into())),
        ("item", Value::String("five".into())),
        ("key", key),
    ] {
        let the = format!("{domain}/{name}").parse()?;
        facts.associate(the, of.parse()?, is, Cardinality::One);
    }
    Ok(facts)
}

fn text(key: &str) -> Value {
    Value::String(key.into())
}

/// The list's entries in the primary, by position.
async fn listed<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<(String, String)>> {
    let of: Entity = LIST.parse()?;
    let stream = branch.claims().select(Selector::new().of(of));
    let held: Vec<_> = stream.perform(session).await?.collect().await;
    let mut entries = Vec::new();
    for fact in held {
        let fact = fact?.to_owned()?;
        if let (Some(at), Value::String(is)) =
            (fact.the.as_str().strip_prefix("todo.order/"), &fact.is)
        {
            entries.push((at.to_string(), is.clone()));
        }
    }
    entries.sort();
    Ok(entries)
}

/// Why a firing of `rule` was set aside, as `dialog.rule/set-aside` says.
fn aside(branch: &Branch, rule: &Entity) -> Result<Vec<String>> {
    let the = "dialog.rule/set-aside".parse()?;
    let said = Selector::new().the(the).of(rule.clone());
    let facts = branch.overlay().scan(&said).into_iter();
    Ok(facts.map(|fact| format!("{:?}", fact.is)).collect())
}

fn entries(of: &[(&str, &str)]) -> Vec<(String, String)> {
    let of = of.iter();
    of.map(|(at, is)| (at.to_string(), is.to_string()))
        .collect()
}

/// A branch whose list holds one, five and nine, with `rules`, which a peer
/// wrote.
async fn open<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rules: &[InductiveRule],
) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut facts = Changes::new();
    for (at, is) in [("N1", "one"), ("N5", "five"), ("N9", "nine")] {
        let the = format!("todo.order/{at}").parse()?;
        facts.associate(the, LIST.parse()?, text(is), Cardinality::Many);
    }
    for rule in rules {
        rule.assert(&mut facts);
    }
    arrive(&branch, session, facts).await?;
    branch.refresh(session).await?;
    branch.induce(session).await?;
    branch.refresh(session).await?;
    Ok(branch)
}

async fn save<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: Changes,
) -> Result<(), CommitError> {
    let staged = branch.transaction().assert(facts);
    staged.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}

async fn command<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    command: Changes,
) -> Result<(), CommitError> {
    let staged = branch.transaction().dispatch(command);
    staged.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// A move whose second rule cannot write is refused with the rule and the
/// reason, and changes nothing; the same move to a place there is lands.
async fn refused<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let untouched = entries(&[("N1", "one"), ("N5", "five"), ("N9", "nine")]);

    // A key the list cannot hold.
    let rule = files("cmd.move")?;
    let branch = open(session, peer, &[takes("cmd.move")?, rule.clone()]).await?;
    let before = branch.revision();
    for key in ["zz", "", "a b", "N!"] {
        let asked = command(&branch, session, asks("cmd.move", "cmd:1", text(key))?).await;
        let Err(CommitError::CommandUnanswered { rule: by, reason }) = &asked else {
            anyhow::bail!("{key:?}: {asked:?}");
        };
        assert_eq!(*by, rule.this(), "{key:?}");
        ensure!(matches!(**reason, CommitError::Key { .. }), "{reason:?}");
        ensure!(reason.to_string().contains(key), "{key:?}: {reason}");
    }
    let asked = command(
        &branch,
        session,
        asks("cmd.move", "cmd:1", Value::UnsignedInt(7))?,
    );
    let asked = asked.await;
    ensure!(
        matches!(
            &asked,
            Err(CommitError::CommandUnanswered { reason, .. })
                if matches!(**reason, CommitError::HeadKeyNotText { .. })
        ),
        "{asked:?}"
    );
    branch.refresh(session).await?;
    assert_eq!(branch.revision(), before);
    assert_eq!(listed(&branch, session).await?, untouched);
    assert_eq!(aside(&branch, &rule.this())?, Vec::<String>::new());

    command(&branch, session, asks("cmd.move", "cmd:1", text("N7"))?).await?;
    let moved = entries(&[("N1", "one"), ("N7", "five"), ("N9", "nine")]);
    assert_eq!(listed(&branch, session).await?, moved);

    // A layer nobody declared, named by the rule or by the command, and one
    // that is no layer.
    let draft =
        |layer: Json| json!({ "draft": { "the": "todo.list/draft", "as": "text:", "in": layer } });
    let named = draft(json!("memory:drafts"));
    let named = puts(named, "cmd.move", &[("item", "draft")])?;
    let bound = [("item", "draft"), ("key", "layer")];
    let bound = puts(draft(var("layer")), "cmd.move", &bound)?;
    let drafts = Value::Entity("memory:drafts".parse()?);
    let nowhere = Value::Entity("mail:box".parse()?);
    for (rule, key, layer) in [
        (&named, text("N7"), "memory:drafts"),
        (&bound, drafts, "memory:drafts"),
        (&bound, nowhere, "mail:box"),
    ] {
        let branch = open(session, peer, &[takes("cmd.move")?, rule.clone()]).await?;
        let asked = command(&branch, session, asks("cmd.move", "cmd:1", key)?).await;
        let Err(CommitError::CommandUnanswered { rule: by, reason }) = &asked else {
            anyhow::bail!("{layer}: {asked:?}");
        };
        assert_eq!(*by, rule.this(), "{layer}");
        ensure!(
            matches!(&**reason, CommitError::UnboundLayer { layer: at, .. } if at == layer),
            "{layer}: {reason:?}"
        );
        assert_eq!(listed(&branch, session).await?, untouched, "{layer}");
    }

    // The peer's rule that can never write refuses the command it reads, and
    // nothing else: a save and another command go on beside it, and the error
    // says which rule to withdraw, after which the command lands.
    let rules = [named.clone(), takes("cmd.move")?, files("cmd.other")?];
    let branch = open(session, peer, &rules).await?;
    let asked = command(&branch, session, asks("cmd.move", "cmd:1", text("N7"))?).await;
    ensure!(
        matches!(&asked, Err(CommitError::CommandUnanswered { rule, .. }) if *rule == rules[0].this()),
        "{asked:?}"
    );
    let said = asked.map_err(|error| error.to_string()).unwrap_err();
    ensure!(
        said.contains(&named.this().to_string()) && said.contains("memory:drafts"),
        "{said}"
    );
    save(&branch, session, asks("todo.note", "note:1", text("N7"))?).await?;
    command(&branch, session, asks("cmd.other", "cmd:2", text("N7"))?).await?;
    let filed = entries(&[
        ("N1", "one"),
        ("N5", "five"),
        ("N7", "five"),
        ("N9", "nine"),
    ]);
    assert_eq!(listed(&branch, session).await?, filed);

    let withdrawn = branch.transaction().retract(named);
    withdrawn.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    command(&branch, session, asks("cmd.move", "cmd:1", text("N7"))?).await?;
    let taken = entries(&[("N1", "one"), ("N7", "five"), ("N9", "nine")]);
    assert_eq!(listed(&branch, session).await?, taken);
    Ok(())
}

/// A command a rule makes of the author's is the author's as well. What a rule
/// concludes of it is not told from what it concludes of a stored fact, so the
/// match over it is set aside.
async fn handed_on<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let untouched = entries(&[("N1", "one"), ("N5", "five"), ("N9", "nine")]);
    let text_field = |domain: &str, name: &str| json!({ "the": format!("{domain}/{name}"), "as": "text:", "in": "channel:" });
    let next = json!({
        "list": { "the": "cmd.file/list", "as": "entity:", "in": "channel:" },
        "item": text_field("cmd.file", "item"),
        "key": text_field("cmd.file", "key")
    });
    let hands: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": next },
        "when": [{
            "assert": { "with": {
                "list": { "the": "cmd.move/list", "as": "entity:" },
                "item": { "the": "cmd.move/item", "as": "text:" },
                "key": { "the": "cmd.move/key", "as": "text:" }
            } },
            "where": {
                "this": var("this"),
                "list": var("list"),
                "item": var("item"),
                "key": var("key")
            }
        }]
    }))?;
    let rules = [takes("cmd.move")?, hands, files("cmd.file")?];
    let branch = open(session, peer, &rules).await?;
    let asked = command(&branch, session, asks("cmd.move", "cmd:1", text("zz"))?).await;
    ensure!(
        matches!(&asked, Err(CommitError::CommandUnanswered { rule, .. }) if *rule == rules[2].this()),
        "{asked:?}"
    );
    assert_eq!(listed(&branch, session).await?, untouched);
    command(&branch, session, asks("cmd.move", "cmd:1", text("N7"))?).await?;
    let moved = entries(&[("N1", "one"), ("N7", "five"), ("N9", "nine")]);
    assert_eq!(listed(&branch, session).await?, moved);

    // The place is concluded of the command, not said by it.
    let concludes: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": {
            "list": { "the": "todo.place/list", "as": "entity:" },
            "item": { "the": "todo.place/item", "as": "text:" },
            "key": { "the": "todo.place/key", "as": "text:" }
        } },
        "when": [{
            "assert": { "with": {
                "list": { "the": "cmd.move/list", "as": "entity:" },
                "item": { "the": "cmd.move/item", "as": "text:" },
                "key": { "the": "cmd.move/key", "as": "text:" }
            } },
            "where": {
                "this": var("this"),
                "list": var("list"),
                "item": var("item"),
                "key": var("key")
            }
        }]
    }))?;
    let rules = [takes("cmd.move")?, files("todo.place")?];
    let branch = open(session, peer, &rules).await?;
    let mut brought = Changes::new();
    (&concludes).assert(&mut brought);
    arrive(&branch, session, brought).await?;
    branch.refresh(session).await?;
    let asked = command(&branch, session, asks("cmd.move", "cmd:1", text("zz"))?).await;
    ensure!(asked.is_ok(), "{asked:?}");
    let said = aside(&branch, &rules[1].this())?;
    ensure!(said.len() == 1 && said[0].contains("zz"), "{said:?}");
    Ok(())
}

/// A peer's rule that cannot write stops no save: not a plain one, not one a
/// command makes, and not one that lands beside what a peer brought.
async fn lands<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let untouched = entries(&[("N1", "one"), ("N5", "five"), ("N9", "nine")]);
    let rule = files("todo.note")?;
    let notes: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": {
            "list": { "the": "todo.note/list", "as": "entity:" },
            "item": { "the": "todo.note/item", "as": "text:" },
            "key": { "the": "todo.note/key", "as": "text:" }
        } },
        "when": [{
            "assert": { "with": {
                "list": { "the": "cmd.note/list", "as": "entity:" },
                "item": { "the": "cmd.note/item", "as": "text:" },
                "key": { "the": "cmd.note/key", "as": "text:" }
            } },
            "where": {
                "this": var("this"),
                "list": var("list"),
                "item": var("item"),
                "key": var("key")
            }
        }]
    }))?;
    let kept = async |branch: &Branch, note: &str| -> Result<()> {
        let of: Entity = note.parse()?;
        let the = "todo.note/item".parse()?;
        let select = branch.claims().select(Selector::new().the(the).of(of));
        let held: Vec<_> = select.perform(session).await?.collect().await;
        assert_eq!(held.len(), 1, "{note} is saved");
        let said = aside(branch, &rule.this())?;
        ensure!(
            said.len() == 1 && said[0].contains("zz"),
            "{note}: {said:?}"
        );
        assert_eq!(listed(branch, session).await?, untouched, "{note}");
        Ok(())
    };

    let branch = open(session, peer, from_ref(&rule)).await?;
    save(&branch, session, asks("todo.note", "note:1", text("zz"))?).await?;
    kept(&branch, "note:1").await?;

    let branch = open(session, peer, &[rule.clone(), notes]).await?;
    command(&branch, session, asks("cmd.note", "note:2", text("zz"))?).await?;
    kept(&branch, "note:2").await?;

    let rules = [rule.clone(), takes("cmd.move")?, files("cmd.move")?];
    let branch = open(session, peer, &rules).await?;
    arrive(&branch, session, asks("todo.note", "note:3", text("zz"))?).await?;
    branch.refresh(session).await?;
    command(&branch, session, asks("cmd.move", "cmd:1", text("N7"))?).await?;
    let said = aside(&branch, &rule.this())?;
    ensure!(said.len() == 1 && said[0].contains("zz"), "{said:?}");
    let moved = entries(&[("N1", "one"), ("N7", "five"), ("N9", "nine")]);
    assert_eq!(listed(&branch, session).await?, moved);
    Ok(())
}

/// A key or a layer that a stored fact gives, a peer's perhaps, refuses no
/// command: the match over it is set aside, and all else lands. So it is where
/// a rule hands the key on in a command of its own, and where one concludes it.
async fn kept_out<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let list = |domain: &str, of: &str| {
        json!({
            "assert": { "with": {
                "list": { "the": format!("{domain}/list"), "as": "entity:" }
            } },
            "where": { "this": var(of), "list": var("list") }
        })
    };
    let note = |key: &str| {
        let mut read = reads("todo.note", &[("item", "item"), ("key", key)]);
        read["assert"]["with"]["item"]["as"] = json!("text:");
        read["assert"]["with"]["list"] = json!({ "the": "todo.note/list", "as": "entity:" });
        read["where"]["list"] = var("list");
        read["where"]["this"] = var("note");
        read
    };
    let fields = |domain: &str, channel: bool| {
        let field = |name: &str, kind: &str| {
            let mut field = json!({ "the": format!("{domain}/{name}"), "as": kind });
            if channel {
                field["in"] = json!("channel:");
            }
            field
        };
        json!({
            "list": field("list", "entity:"),
            "item": field("item", "text:"),
            "key": field("key", "text:")
        })
    };
    let body = |key: &str| json!([list("cmd.tidy", "asked"), note(key)]);
    let renamed = |json: Json, from: &str, to: &str| -> Result<Json> {
        let from = serde_json::to_string(&var(from))?;
        let to = serde_json::to_string(&var(to))?;
        Ok(serde_json::from_str(
            &serde_json::to_string(&json)?.replace(&from, &to),
        )?)
    };

    let straight: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "entry": entry() } },
        "when": renamed(renamed(body("entry/key"), "list", "this")?, "item", "entry")?
    }))?;
    let hands: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": fields("cmd.file", true) },
        "when": renamed(body("key"), "note", "this")?
    }))?;
    let concludes: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": fields("todo.place", false) },
        "when": renamed(body("key"), "note", "this")?
    }))?;
    let mut deduction = Changes::new();
    (&concludes).assert(&mut deduction);

    let filed = entries(&[("N1", "one"), ("N3", "five"), ("N9", "nine")]);
    for (name, rules, writes, brought) in [
        ("straight", vec![straight.clone()], straight, Changes::new()),
        (
            "handed on",
            vec![hands, files("cmd.file")?],
            files("cmd.file")?,
            Changes::new(),
        ),
        (
            "concluded",
            vec![files("todo.place")?],
            files("todo.place")?,
            deduction,
        ),
    ] {
        let rules = [rules, vec![takes("cmd.tidy")?]].concat();
        let branch = open(session, peer, &rules).await?;
        let mut arrived = brought;
        asks("todo.note", "note:1", text("N3"))?.assert(&mut arrived);
        asks("todo.note", "note:2", text("zz"))?.assert(&mut arrived);
        arrive(&branch, session, arrived).await?;
        branch.refresh(session).await?;
        let asked = command(&branch, session, asks("cmd.tidy", "cmd:1", text("N7"))?).await;
        ensure!(asked.is_ok(), "{name}: {asked:?}");
        assert_eq!(listed(&branch, session).await?, filed, "{name}");
        let said = aside(&branch, &writes.this())?;
        ensure!(
            said.len() == 1 && said[0].contains("zz"),
            "{name}: {said:?}"
        );
    }

    let drafts: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "draft": {
            "the": "todo.list/draft", "as": "text:", "in": var("layer")
        } } },
        "when": renamed(renamed(body("layer"), "list", "this")?, "item", "draft")?
    }))?;
    let rules = [drafts.clone(), takes("cmd.tidy")?];
    let branch = open(session, peer, &rules).await?;
    let nowhere = Value::Entity("memory:drafts".parse()?);
    arrive(&branch, session, asks("todo.note", "note:1", nowhere)?).await?;
    branch.refresh(session).await?;
    command(&branch, session, asks("cmd.tidy", "cmd:1", text("N7"))?).await?;
    let taken = entries(&[("N1", "one"), ("N9", "nine")]);
    assert_eq!(listed(&branch, session).await?, taken);
    let said = aside(&branch, &drafts.this())?;
    ensure!(
        said.len() == 1 && said[0].contains("memory:drafts"),
        "{said:?}"
    );
    Ok(())
}

/// A rule that hands a command on to itself does not settle, so it is set aside
/// and the commit's rules run again without it. What it handed on is then no
/// command: a match over a stored fact of the same relation and entity is set
/// aside for that fact's key, and the command lands.
async fn started_again<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let field = |name: &str, kind: &str| json!({ "the": format!("cmd.loop/{name}"), "as": kind, "in": "channel:" });
    let mut again = reads("cmd.loop", &[("item", "item"), ("key", "key")]);
    again["assert"]["with"]["item"]["as"] = json!("text:");
    again["assert"]["with"]["key"]["as"] = json!("text:");
    again["assert"]["with"]["list"] = json!({ "the": "cmd.loop/list", "as": "entity:" });
    again["where"]["list"] = var("list");
    again["where"]["this"] = var("this");
    let turns: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": {
            "list": field("list", "entity:"),
            "item": field("item", "text:"),
            "key": field("key", "text:")
        } },
        "when": [again]
    }))?;
    let mark = json!({ "mark": { "the": "todo.list/mark", "as": "text:" } });
    let marks = puts(mark.clone(), "cmd.loop", &[("item", "mark")])?;
    let mut asked = reads("cmd.loop", &[("key", "entry/key")]);
    asked["assert"]["with"]["key"]["as"] = json!("text:");
    asked["assert"]["with"]["list"] = json!({ "the": "cmd.loop/list", "as": "entity:" });
    asked["where"]["list"] = var("this");
    asked["where"]["this"] = var("asked");
    let files: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "entry": entry() } },
        "when": [
            { "assert": { "with": mark }, "where": { "this": var("this"), "mark": var("entry") } },
            asked
        ]
    }))?;

    let branch = open(session, peer, &[turns.clone(), marks, files.clone()]).await?;
    let mut arrived = asks("cmd.loop", "cmd:1", text("zz"))?;
    let item = "cmd.loop/item".parse()?;
    arrived.associate(item, "cmd:1".parse()?, text("old"), Cardinality::One);
    arrive(&branch, session, arrived).await?;
    branch.refresh(session).await?;
    let asked = command(&branch, session, asks("cmd.loop", "cmd:1", text("N7"))?).await;
    ensure!(asked.is_ok(), "{asked:?}");
    let said = aside(&branch, &turns.this())?;
    ensure!(
        said.iter().any(|said| said.contains("did not settle")),
        "{said:?}"
    );
    let said = aside(&branch, &files.this())?;
    ensure!(said.iter().any(|said| said.contains("zz")), "{said:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_command_a_rule_cannot_answer() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    refused(&session, &peer).await?;
    handed_on(&session, &peer).await
}

#[dialog_common::test]
async fn it_lands_a_save_beside_a_rule_that_cannot_write() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    lands(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_command_a_rule_cannot_answer_on_a_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    refused(&session, &peer).await?;
    handed_on(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lands_a_save_beside_a_rule_that_cannot_write_on_a_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    lands(&session, &peer).await
}

#[dialog_common::test]
async fn it_lands_a_command_beside_a_stored_key_no_list_holds() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    kept_out(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lands_a_command_beside_a_stored_key_no_list_holds_on_a_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    kept_out(&session, &peer).await
}

#[dialog_common::test]
async fn it_reads_no_command_a_run_that_started_again_handed_on() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    started_again(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_no_command_a_run_that_started_again_handed_on_on_a_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    started_again(&session, &peer).await
}
