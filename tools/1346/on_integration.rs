//! Which of the losses listed on #1346 this release has too.

use anyhow::Result;
use dialog_corpus::{Entity, Statement as _, Relation as CorpusRelation, Selector, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptConclusion, ConceptQuery, InductiveRule, Parameters,
    Term,
};
use futures_util::{StreamExt as _, TryStreamExt as _};
use serde_json::{Value as Json, json};

use crate::helpers::test_repo;
use crate::{Branch, Download, LayerDeclaration, LayerType, Stack};

type Env<S> = Peer<S, Session>;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn text(is: &str) -> Value {
    Value::String(is.into())
}

fn claim(the: &str, of: &str, is: Value, cardinality: Cardinality) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>().unwrap()),
        of: of.parse().unwrap(),
        is,
        cardinality: Some(cardinality),
    }
}

fn one(the: &str, is: Value) -> AttributeStatement {
    claim(the, "doc:1", is, Cardinality::One)
}

/// Every value stored in the primary for `the` of doc:1.
async fn stored<S: PeerSpace>(branch: &Branch, env: &Env<S>, the: &str) -> Result<Vec<String>> {
    branch.refresh(env).await?;
    let rows: Vec<_> = branch
        .claims()
        .select(Selector::new().the(the.parse()?).of("doc:1".parse()?))
        .perform(env)
        .await?
        .try_collect()
        .await?;
    let mut held = Vec::new();
    for row in rows {
        held.push(short(&row.to_owned()?.is));
    }
    held.sort();
    Ok(held)
}

fn short(value: &Value) -> String {
    match value {
        Value::String(text) => text.to_string(),
        Value::Entity(of) => format!("<{of}>"),
        other => format!("{other:?}"),
    }
}

fn asked(the: Json, kind: Option<&str>, layer: Option<&str>) -> Result<ConceptQuery> {
    let mut field = json!({ "the": the, "pick": "last" });
    if let Some(kind) = kind {
        field["as"] = json!(kind);
    }
    if let Some(layer) = layer {
        field["in"] = json!(layer);
    }
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::from("doc:1".parse::<Entity>()?).into());
    terms.insert("v".into(), Term::var("v"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": { "v": field } }))?,
        terms,
    })
}

/// What a read of one value answers.
async fn read<S: PeerSpace>(
    branch: &Branch,
    env: &Env<S>,
    the: &str,
    kind: Option<&str>,
) -> Result<Vec<String>> {
    branch.refresh(env).await?;
    let rows: Vec<ConceptConclusion> = branch
        .select(asked(json!(the), kind, None)?)
        .perform(env)
        .try_vec()
        .await?;
    Ok(rows.iter().filter_map(|row| row.view("v").flatten()).map(|view| short(&view.to_value().unwrap())).collect())
}

/// The same through a stack, of one layer or of all it shows.
async fn read_in<S: PeerSpace>(
    stack: &Stack,
    env: &Env<S>,
    the: &str,
    layer: Option<&str>,
) -> Result<Vec<String>> {
    let rows: Vec<ConceptConclusion> = stack
        .query()
        .select(asked(json!(the), Some("text:"), layer)?)
        .perform(env)
        .try_vec()
        .await?;
    Ok(rows.iter().filter_map(|row| row.view("v").flatten()).map(|view| short(&view.to_value().unwrap())).collect())
}

async fn write<S: PeerSpace, W: dialog_corpus::Statement + 'static>(
    branch: &Branch,
    env: &Env<S>,
    what: W,
) -> Result<()> {
    branch.transaction().assert(what).commit().publish().perform(env).await?;
    branch.refresh(env).await?;
    Ok(())
}

async fn pull<S: PeerSpace>(env: &Env<S>, from: &Branch, into: &Branch) -> Result<()> {
    into.pull(Download::MinimalRanges).from(from).perform(env).await?;
    into.refresh(env).await?;
    Ok(())
}

/// `head` of ?this is what `cmd/<name>` says, as tonk's commands write.
fn command(name: &str, head: &str, layer: Option<&str>, message: Option<&str>) -> Result<InductiveRule> {
    let mut field = json!({ "the": head, "as": "text:", "pick": "last" });
    if let Some(layer) = layer {
        field["in"] = json!(layer);
    }
    let mut is = json!({ "the": format!("cmd.{name}/is"), "as": "text:" });
    let mut of = json!({ "the": format!("cmd.{name}/of"), "as": "entity:" });
    if let Some(layer) = message {
        is["in"] = json!(layer);
        of["in"] = json!(layer);
    }
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "v": field } },
        "when": [{
            "assert": { "with": { "v": is, "of": of } },
            "where": { "this": var("cmd"), "v": var("v"), "of": var("this") }
        }]
    }))?)
}

fn says(name: &str, cmd: &str, is: &str) -> [AttributeStatement; 2] {
    let of: Entity = "doc:1".parse().unwrap();
    [
        claim(&format!("cmd.{name}/is"), cmd, text(is), Cardinality::One),
        claim(&format!("cmd.{name}/of"), cmd, Value::Entity(of), Cardinality::One),
    ]
}

async fn invoke<S: PeerSpace>(branch: &Branch, env: &Env<S>, cmd: &str, is: &str) -> Result<()> {
    let [a, b] = says("put", cmd, is);
    branch.transaction().dispatch(a).dispatch(b).commit().publish().perform(env).await?;
    branch.refresh(env).await?;
    Ok(())
}

/// #1376: p, r, q stored, one after the other; an effect writes p.
#[dialog_common::test]
async fn zz_1376() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    for held in [vec!["p", "q"], vec!["p", "r", "q"]] {
        for by_rule in [false, true] {
            let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
            write(&branch, &env, command("put", "doc/tag", None, None)?).await?;
            for value in &held {
                write(&branch, &env, claim("doc/tag", "doc:1", text(value), Cardinality::Many)).await?;
            }
            let before = read(&branch, &env, "doc/tag", Some("text:")).await?;
            if by_rule {
                invoke(&branch, &env, "cmd:1", "p").await?;
            } else {
                write(&branch, &env, one("doc/tag", text("p"))).await?;
            }
            println!("ZZ 1376 held {held:?} read {before:?}; p written by {}: read {:?}, stored {:?}",
                if by_rule { "a rule" } else { "a commit" },
                read(&branch, &env, "doc/tag", Some("text:")).await?, stored(&branch, &env, "doc/tag").await?);
        }
    }
    Ok(())
}

/// #1819 and #759: three devices rename one thing side by side, by a
/// command; then one of them says each of the names again, or a new one.
#[dialog_common::test]
async fn zz_1819() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    for rivals in [2, 3] {
        let mut lost = 0;
        let mut rows = Vec::new();
        for round in 0..12 {
            let repo = test_repo(&env, &peer).await;
            let mut devices = Vec::new();
            for name in ["a", "b", "c"].iter().take(rivals) {
                devices.push(repo.branch(*name).open().perform(&env).await?);
            }
            write(&devices[0], &env, command("put", "doc/tag", None, None)?).await?;
            for other in &devices[1..] {
                pull(&env, &devices[0], other).await?;
            }
            for (device, name) in devices.iter().zip(["a", "b", "c"]) {
                invoke(device, &env, "cmd:1", name).await?;
            }
            for other in &devices[1..] {
                pull(&env, other, &devices[0]).await?;
            }
            let says = ["a", "b", "c", "new"][round % 4];
            let before = read(&devices[0], &env, "doc/tag", Some("text:")).await?;
            invoke(&devices[0], &env, "cmd:2", says).await?;
            let after = read(&devices[0], &env, "doc/tag", Some("text:")).await?;
            let left = stored(&devices[0], &env, "doc/tag").await?;
            if after != [says] {
                lost += 1;
                rows.push(format!("reads {before:?}, a rule writes {says}, reads {after:?}, stored {left:?}"));
            } else if round == 3 {
                // #759: what a retraction of the save brings back.
                devices[0].transaction().retract(claim("doc/tag", "doc:1", text("new"), Cardinality::Many))
                    .commit().publish().perform(&env).await?;
                println!("ZZ 759 {rivals} devices: saved new, stored {left:?}; retracted, reads {:?}",
                    read(&devices[0], &env, "doc/tag", Some("text:")).await?);
            }
        }
        println!("ZZ 1819 {rivals} devices: {lost} of 12 saves by a rule lost: {rows:#?}");
    }
    Ok(())
}

/// #1363: the ring of the issue, two replicas that sync in turn.
#[dialog_common::test]
async fn zz_1363() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let turns = |from: &str, to: &str| -> Result<InductiveRule> {
        Ok(serde_json::from_value(json!({
            "assert!": { "with": { "v": { "the": "doc/tag", "as": "text:", "pick": "last" } } },
            "when": [
                { "assert": { "with": { "v": { "the": "doc/tag", "as": "text:", "pick": "last" } } },
                  "where": { "this": var("this"), "v": from } },
                { "assert": "==", "where": { "this": var("v"), "is": to } }
            ]
        }))?)
    };
    for way in ["local", "merge"] {
        for (left, right) in [("w", "v"), ("w", "w"), ("w", "x")] {
            let (mut rests, mut last, mut errors) = (0, std::collections::BTreeMap::<String, usize>::new(), std::collections::BTreeSet::new());
            for _ in 0..6 {
                let repo = test_repo(&env, &peer).await;
                let upstream = repo.branch("up").open().perform(&env).await?;
                write(&upstream, &env, one("doc/zero", text("0"))).await?;
                let mut stacks = Vec::new();
                for name in ["a", "b"] {
                    let branch = repo.branch(name).open().perform(&env).await?;
                    branch.set_upstream(&upstream).perform(&env).await?;
                    stacks.push(branch.stack().perform(&env).await?);
                }
                for (at, rule) in [(0, turns("w", "v")?), (usize::from(way == "merge"), turns("v", "w")?)] {
                    if let Err(error) = stacks[at].assert(rule).perform(&env).await { errors.insert(format!("install: {error}")); }
                }
                if way == "local" {
                    for stack in &stacks { stack.sync(Download::MinimalRanges).perform(&env).await?; }
                }
                for (stack, is) in stacks.iter().zip([left, right]) {
                    if let Err(error) = stack.assert(one("doc/tag", text(is))).perform(&env).await { errors.insert(format!("write {is}: {error}")); }
                }
                let mut heads = Vec::new();
                let mut said = Vec::new();
                for _ in 0..12 {
                    said.clear();
                    for stack in &stacks {
                        if let Err(error) = stack.sync(Download::MinimalRanges).perform(&env).await { errors.insert(format!("sync: {error}")); }
                        said.push(read(stack.primary(), &env, "doc/tag", Some("text:")).await?);
                    }
                    heads.push(stacks.iter().map(|stack| stack.primary().revision().map(|head| head.version())).collect::<Vec<_>>());
                }
                rests += usize::from(heads[9] == heads[11] && heads[10] == heads[11]);
                *last.entry(format!("{said:?}")).or_default() += 1;
            }
            println!("ZZ 1363 {way} ({left}, {right}): comes to rest in {rests} of 6, reads at last {last:?}, errors {errors:?}");
        }
    }
    Ok(())
}

/// #1510 and #1542: numbers of a many-valued cell; a value of another type.
#[dialog_common::test]
async fn zz_types() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
    write(&branch, &env, claim("doc/size", "doc:1", Value::Float(4.3), Cardinality::Many)).await?;
    branch.transaction().retract(claim("doc/size", "doc:1", Value::UnsignedInt(4), Cardinality::Many))
        .commit().publish().perform(&env).await?;
    println!("ZZ 1510 4.3 stored, 4 retracted: {:?}", stored(&branch, &env, "doc/size").await?);
    write(&branch, &env, one("doc/size", Value::UnsignedInt(4))).await?;
    println!("ZZ 1510 4.3 stored, 4 saved as the one value: {:?}", stored(&branch, &env, "doc/size").await?);
    for (first, then) in [(Value::Float(2.0), text("t")), (text("a"), Value::UnsignedInt(3)),
        (Value::Entity("e:2".parse()?), text("a"))] {
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        for value in [&first, &then, &first] {
            write(&branch, &env, one("doc/any", value.clone())).await?;
        }
        println!("ZZ 1542 {first:?}, {then:?}, the first again: reads {:?}, stored {:?}",
            read(&branch, &env, "doc/any", None).await?, stored(&branch, &env, "doc/any").await?);
    }
    Ok(())
}

/// #1834: a text and an entity of one spelling, many commits, a merge.
#[dialog_common::test]
async fn zz_1834() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let mut gone = 0;
    for _ in 0..10 {
        let repo = test_repo(&env, &peer).await;
        let r0 = repo.branch("r0").open().perform(&env).await?;
        let r1 = repo.branch("r1").open().perform(&env).await?;
        r0.transaction()
            .assert(claim("item/tag", "doc:1", text("id:a"), Cardinality::Many))
            .assert(claim("item/tag", "doc:1", Value::Entity("id:a".parse()?), Cardinality::Many))
            .commit().publish().perform(&env).await?;
        pull(&env, &r0, &r1).await?;
        for n in 0..12 {
            write(&r0, &env, claim("other/a", &format!("a:{n}"), text("x"), Cardinality::Many)).await?;
            write(&r1, &env, claim("other/b", &format!("b:{n}"), text("x"), Cardinality::Many)).await?;
        }
        r1.transaction().retract(claim("item/tag", "doc:1", text("id:a"), Cardinality::Many))
            .commit().publish().perform(&env).await?;
        let before = stored(&r1, &env, "item/tag").await?;
        pull(&env, &r0, &r1).await?;
        let after = stored(&r1, &env, "item/tag").await?;
        gone += usize::from(before == ["<id:a>"] && after.is_empty());
    }
    println!("ZZ 1834 the entity is gone in {gone} of 10");
    Ok(())
}

/// Whether the pieces of the two programs above work by themselves here.
#[dialog_common::test]
async fn zz_1_pieces() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "v": { "the": "doc/tag", "as": "text:", "pick": "last" } } },
        "when": [
            { "assert": { "with": { "v": { "the": "doc/tag", "as": "text:", "pick": "last" } } },
              "where": { "this": var("this"), "v": "v" } },
            { "assert": "==", "where": { "this": var("v"), "is": "w" } }
        ]
    }))?;
    write(&branch, &env, rule).await?;
    write(&branch, &env, one("doc/tag", text("v"))).await?;
    println!("ZZ 1363 the second rule alone: v saved, reads {:?}", read(&branch, &env, "doc/tag", Some("text:")).await?);
    Ok(())
}
