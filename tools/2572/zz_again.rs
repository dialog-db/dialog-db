//! Programs of the review of #2572. `ZZ_OFF=1` takes its change out.
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::InductiveRule;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use crate::Branch;
use crate::helpers::test_repo;

type Env = dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>;

fn t(text: &str) -> Value {
    Value::String(text.into())
}
fn e(text: &str) -> Value {
    Value::Entity(text.parse().unwrap())
}

async fn put(branch: &Branch, env: &Env, writes: &[(&str, Value)]) -> Result<String> {
    let mut changes = Changes::new();
    for (the, is) in writes {
        changes.associate(the.parse()?, "t:0".parse()?, is.clone(), Cardinality::One);
    }
    let was = branch.revision();
    let done = branch.transaction().assert(changes).commit().publish().perform(env).await;
    branch.refresh(env).await?;
    let moved = if branch.revision() == was { "still" } else { "moved" };
    Ok(match done {
        Ok(_) => moved.to_string(),
        Err(error) => format!("REFUSED {error:?}").chars().take(200).collect(),
    })
}

/// The values stored of a relation, the newest last.
async fn held(branch: &Branch, env: &Env, the: &str) -> Result<String> {
    let facts = branch.claims().select(Selector::new().the(the.parse()?).of("t:0".parse()?)).to_owned().perform(env).await?;
    let mut facts: Vec<_> = facts.try_collect().await?;
    facts.sort_by_key(|fact| format!("{:?}", fact.is));
    Ok(facts.iter().map(|fact| format!("{:?}", fact.is)).collect::<Vec<_>>().join(" "))
}

async fn any(branch: &Branch, env: &Env, the: &str) -> Result<String> {
    use dialog_query::query::Output as _;
    let mut terms = dialog_query::Parameters::new();
    for name in ["this", "v"] {
        terms.insert(name.into(), dialog_query::Term::<dialog_query::Any>::var(name));
    }
    let predicate = serde_json::from_value(json!({ "with": { "v": { "the": the } } }))?;
    let rows = branch.select(dialog_query::ConceptQuery { predicate, terms }).perform(env).try_vec().await?;
    let mut said = Vec::new();
    for row in &rows {
        said.push(format!("{:?}", row.view("v")));
    }
    Ok(said.join(" "))
}

async fn branch(rules: &[Json]) -> Result<(Env, Branch, String)> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut installs = branch.transaction();
    for rule in rules {
        installs = installs.assert(serde_json::from_value::<InductiveRule>(rule.clone())?);
    }
    let mut mark = Changes::new();
    mark.associate("doc/made".parse()?, "t:0".parse()?, t("x"), Cardinality::One);
    let said = match installs.assert(mark).commit().publish().perform(&env).await {
        Ok(_) => String::new(),
        Err(error) => format!("REFUSED {error:?}").chars().take(160).collect(),
    };
    branch.refresh(&env).await?;
    Ok((env, branch, said))
}

/// A form of two fields over one relation, of two kinds, saved unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn zz_form_saved_unchanged() -> Result<()> {
    for (a, b) in [(t("a"), e("e:1")), (t("b"), e("e:1")), (t("c"), e("e:1")), (t("a"), Value::UnsignedInt(3)), (t("a"), Value::Boolean(true)), (e("e:1"), Value::Boolean(true))] {
        let (env, branch, _) = branch(&[]).await?;
        let mut said = Vec::new();
        for _ in 0..5 {
            let moved = put(&branch, &env, &[("p/x", a.clone()), ("p/x", b.clone())]).await?;
            said.push(format!("{moved} {}", any(&branch, &env, "p/x").await?));
        }
        println!("A1 {a:?} {b:?}: {}", said.join(", "));
    }
    Ok(())
}

fn copies(from: &str, to: &str, kind: &str, on: bool) -> Json {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = json!({ "assert": { "with": { "v": { "the": from, "as": kind } } }, "where": { "this": var("this"), "v": var("v") } });
    let mut rule = json!({ "assert!": { "with": { "v": { "the": to, "as": kind } } }, "when": [read.clone()] });
    if on {
        rule["on"] = json!([read]);
    }
    rule
}

/// Two relations kept alike by two effects, and an effect that writes what it
/// read, where the commit writes two kinds of value into one cell.
#[tokio::test(flavor = "multi_thread")]
async fn zz_effects_rest() -> Result<()> {
    let sets: Vec<(&str, Vec<Json>)> = vec![
        ("text both ways", vec![copies("p/x", "q/y", "text:", false), copies("q/y", "p/x", "text:", false)]),
        ("text and entity both ways", vec![copies("p/x", "q/y", "text:", false), copies("q/y", "p/x", "text:", false), copies("p/x", "q/y", "entity:", false), copies("q/y", "p/x", "entity:", false)]),
        ("text onto itself", vec![copies("p/x", "p/x", "text:", false)]),
        ("one way each kind", vec![copies("p/x", "q/y", "text:", false), copies("p/x", "q/y", "entity:", false)]),
    ];
    for (name, rules) in sets {
        for pair in [("a", "e:1"), ("b", "e:1"), ("c", "e:2"), ("d", "e:3")] {
            let (env, branch, refused) = branch(&rules).await?;
            if !refused.is_empty() {
                println!("A2 {name}: {refused}");
                break;
            }
            let mut said = Vec::new();
            for writes in [
                vec![("p/x", t(pair.0)), ("p/x", e(pair.1))],
                vec![("doc/other", t("1"))],
                vec![("p/x", t("later"))],
                vec![("p/x", t(pair.0))],
                vec![("p/x", e(pair.1))],
                vec![("p/x", t(pair.0)), ("p/x", e(pair.1))],
                vec![("p/x", t(pair.0)), ("p/x", e(pair.1))],
            ] {
                let at = std::time::Instant::now();
                let moved = put(&branch, &env, &writes).await?;
                said.push(format!("{moved} x=[{}] y=[{}] any {} | {} {}ms", held(&branch, &env, "p/x").await?, held(&branch, &env, "q/y").await?, any(&branch, &env, "p/x").await?, any(&branch, &env, "q/y").await?, at.elapsed().as_millis()));
            }
            println!("A2 {name} {pair:?}:\n    {}", said.join("\n    "));
        }
    }
    Ok(())
}

async fn take(branch: &Branch, env: &Env, the: &str, is: Value) -> Result<()> {
    let mut changes = Changes::new();
    changes.dissociate(the.parse()?, "t:0".parse()?, is);
    branch.transaction().assert(changes).commit().publish().perform(env).await?;
    branch.refresh(env).await?;
    Ok(())
}

/// A value written again over another, then each taken back, on the device
/// that wrote it and on one that pulls; and written again on one device while
/// another takes it back, edits it or takes the other back.
#[tokio::test(flavor = "multi_thread")]
async fn zz_taken_back() -> Result<()> {
    use crate::Download;
    let n = || Value::UnsignedInt(2);
    for (one, two, three) in [(n(), t("t"), Value::UnsignedInt(5)), (t("t"), n(), t("u")), (e("e:1"), t("t"), e("e:2"))] {
        for case in ["again", "take one", "take two", "edit one", "edit two", "take one before", "save two"] {
            let (env, peer) = test_session_with_peer().await;
            let repo = test_repo(&env, &peer).await;
            let hub = repo.branch("hub").open().perform(&env).await?;
            let a = repo.branch("a").open().perform(&env).await?;
            let b = repo.branch("b").open().perform(&env).await?;
            for branch in [&a, &b] {
                branch.set_upstream(&hub).perform(&env).await?;
            }
            put(&a, &env, &[("p/x", one.clone())]).await?;
            put(&a, &env, &[("p/x", two.clone())]).await?;
            a.push().perform(&env).await?;
            b.pull(Download::MinimalRanges).perform(&env).await?;
            b.refresh(&env).await?;
            let saved = put(&a, &env, &[("p/x", one.clone())]).await?;
            match case {
                "take one" => take(&b, &env, "p/x", one.clone()).await?,
                "take two" => take(&b, &env, "p/x", two.clone()).await?,
                "edit one" => drop(put(&b, &env, &[("p/x", three.clone())]).await?),
                "edit two" => drop(put(&b, &env, &[("p/x", if matches!(two, Value::String(_)) { t("new") } else { Value::UnsignedInt(9) })]).await?),
                "save two" => drop(put(&b, &env, &[("p/x", two.clone())]).await?),
                _ => {}
            }
            a.push().perform(&env).await?;
            b.pull(Download::MinimalRanges).perform(&env).await?;
            b.push().perform(&env).await?;
            b.refresh(&env).await?;
            a.pull(Download::MinimalRanges).perform(&env).await?;
            a.refresh(&env).await?;
            let mut said = vec![format!("saved {saved}")];
            for (name, branch) in [("a", &a), ("b", &b)] {
                said.push(format!("{name} [{}] any {}", held(branch, &env, "p/x").await?, any(branch, &env, "p/x").await?));
            }
            take(&b, &env, "p/x", one.clone()).await?;
            said.push(format!("b takes one: [{}] any {}", held(&b, &env, "p/x").await?, any(&b, &env, "p/x").await?));
            b.push().perform(&env).await?;
            a.pull(Download::MinimalRanges).perform(&env).await?;
            a.refresh(&env).await?;
            said.push(format!("a pulls it: [{}]", held(&a, &env, "p/x").await?));
            println!("A3 {one:?} {two:?} {case}: {}", said.join(" ; "));
        }
    }
    Ok(())
}
